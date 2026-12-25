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

// Package listenerid identifies the socket a net.Listener holds, so that a
// listener a server closed is recognised when it is handed over again --
// wrapped or not -- without comparing listeners with == (interface equality
// panics on a dynamic type that is not comparable, and a listener option
// accepts any net.Listener). pkg/server and pkg/api/mcp share it (#2640,
// #2636).
package listenerid

import (
	"net"
	"reflect"
	"sync"
	"weak"
)

// maxUnwrap bounds how many wrappers Of looks through, so a wrapper that
// holds itself cannot loop it.
const maxUnwrap = 32

// listenerType is the type of net.Listener.
var listenerType = reflect.TypeFor[net.Listener]()

// ID identifies the socket a listener holds: the dynamic type and address of
// the innermost pointer-shaped listener Of reached. IDs compare with ==.
type ID struct {
	typ reflect.Type
	// ptr is a weak pointer: a record of closed listeners keeps none of them
	// reachable, and two weak pointers compare equal only when made from one
	// live object, so a fresh listener the allocator places where a reclaimed
	// one was is not taken for it.
	ptr weak.Pointer[byte]
}

// Live reports whether the listener id was taken from is still reachable.
// An ID of a reclaimed listener matches no listener any more.
func (id ID) Live() bool { return id.ptr.Value() != nil }

// Of returns the identity of the socket ln holds: the innermost
// pointer-shaped listener reached by looking through every wrapper that
// holds exactly one listener (a struct, or a pointer to one, with a single
// field whose type is a net.Listener, an embedded net.Listener among them).
// ok is false when ln holds no pointer-shaped listener it can reach.
func Of(ln net.Listener) (id ID, ok bool) {
	v := reflect.ValueOf(ln)
	for range maxUnwrap {
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return id, ok
			}
			v = v.Elem()
		case reflect.Pointer:
			if v.IsNil() {
				return id, ok
			}
			// Every pointer to a zero-size value may share one address, so
			// such a pointer identifies nothing.
			if v.Elem().Type().Size() == 0 {
				return id, ok
			}
			id, ok = pointerID(v), true
			if v.Elem().Kind() != reflect.Struct {
				return id, ok
			}
			v = v.Elem()
		case reflect.Chan, reflect.Map:
			if v.IsNil() {
				return id, ok
			}
			return pointerID(v), true
		case reflect.Struct:
			inner, found := soleListenerField(v)
			if !found {
				return id, ok
			}
			v = inner
		default:
			return id, ok
		}
	}
	return id, ok
}

// pointerID is the identity of the object the pointer, channel or map v
// refers to. The address is viewed as a *byte only to key a weak pointer to
// that object; it is never dereferenced.
func pointerID(v reflect.Value) ID {
	return ID{typ: v.Type(), ptr: weak.Make((*byte)(v.UnsafePointer()))}
}

// soleListenerField returns the one field of the struct v whose type is a
// net.Listener, and false when v has none or more than one: a wrapper of
// several listeners has no single socket to stand for.
func soleListenerField(v reflect.Value) (reflect.Value, bool) {
	var field reflect.Value
	found := 0
	for i := range v.NumField() {
		if v.Type().Field(i).Type.Implements(listenerType) {
			field = v.Field(i)
			found++
		}
	}
	return field, found == 1
}

// Closed records every listener a server closed while the listener is still
// reachable, so each one is refused when handed over again. A listener whose
// socket Of cannot establish is not recorded: a listener is refused only on
// positive evidence that it is one already closed, never every listener of
// its type. The zero value is ready for use; it is safe for concurrent use.
type Closed struct {
	mu  sync.Mutex
	ids []ID
}

// Note records ln as closed.
func (c *Closed) Note(ln net.Listener) {
	id, ok := Of(ln)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.hasLocked(id) {
		return
	}
	c.ids = append(c.ids, id)
}

// Has reports whether ln holds a socket Note recorded.
func (c *Closed) Has(ln net.Listener) bool {
	id, ok := Of(ln)
	if !ok {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hasLocked(id)
}

// hasLocked reports whether id is recorded, dropping the record of every
// listener no longer reachable. c.mu is held.
func (c *Closed) hasLocked(id ID) bool {
	found := false
	kept := c.ids[:0]
	for _, closed := range c.ids {
		if !closed.Live() {
			continue
		}
		if closed == id {
			found = true
		}
		kept = append(kept, closed)
	}
	clear(c.ids[len(kept):])
	c.ids = kept
	return found
}
