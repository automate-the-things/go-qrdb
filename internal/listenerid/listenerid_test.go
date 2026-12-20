// Copyright (c) 2025 Jeremy Hahn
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

package listenerid

import (
	"net"
	"runtime"
	"testing"
)

// funcWrapped is a value-type wrapper holding a func, so two copies of it
// cannot be compared with ==.
type funcWrapped struct {
	net.Listener
	hook func()
}

// pairWrapped holds two listeners, so it stands for no single socket.
type pairWrapped struct {
	net.Listener
	other net.Listener
}

// stubListener supplies the methods of net.Listener to the listener shapes
// below; none of them is ever served.
type stubListener struct{}

func (stubListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (stubListener) Close() error              { return nil }
func (stubListener) Addr() net.Addr            { return nil }

// chanListener is a listener whose identity is a channel.
type chanListener chan net.Conn

func (chanListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (chanListener) Close() error              { return nil }
func (chanListener) Addr() net.Addr            { return nil }

// intListener is a pointer-shaped listener to a value that is no struct.
type intListener int

func (*intListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (*intListener) Close() error              { return nil }
func (*intListener) Addr() net.Addr            { return nil }

// zeroListener has size zero: every pointer to one may share an address.
type zeroListener struct{}

func (*zeroListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (*zeroListener) Close() error              { return nil }
func (*zeroListener) Addr() net.Addr            { return nil }

// valueListener is a listener held by value that wraps none.
type valueListener struct {
	stubListener
	n int
}

// heapListener is a pointer-shaped listener large enough to be its own
// allocation, so the collector reclaims it once nothing references it.
type heapListener struct {
	stubListener
	ref *int
	pad [8]int
}

// loopListener holds itself, so unwrapping it never reaches an end.
type loopListener struct{ net.Listener }

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// TestOf_WrappersShareTheSocketIdentity: a listener bare, inside a
// non-comparable value wrapper and inside a pointer wrapper all get one ID;
// another socket gets a different one, and a wrapper of two listeners none.
func TestOf_WrappersShareTheSocketIdentity(t *testing.T) {
	ln, other := listen(t), listen(t)
	bare, ok := Of(ln)
	if !ok || !bare.Live() {
		t.Fatalf("Of(bare listener) = %v, live %v; want a live ID", ok, bare.Live())
	}
	for name, wrapped := range map[string]net.Listener{
		"value wrapper with a func": funcWrapped{Listener: ln, hook: func() {}},
		"pointer wrapper":           &funcWrapped{Listener: ln},
		"wrapper of a wrapper":      funcWrapped{Listener: &funcWrapped{Listener: ln}},
	} {
		id, ok := Of(wrapped)
		if !ok || id != bare {
			t.Fatalf("Of(%s) = (%v, %v), want the bare listener's ID", name, id, ok)
		}
	}
	if id, ok := Of(other); !ok || id == bare {
		t.Fatalf("Of(another socket) = (%v, %v), want a different ID", id, ok)
	}
	if _, ok := Of(pairWrapped{Listener: ln, other: other}); ok {
		t.Fatal("Of(a wrapper of two listeners) found a single socket")
	}
	if _, ok := Of(nil); ok {
		t.Fatal("Of(nil) found a socket")
	}
}

// TestOf_ListenerShapes: a channel and a pointer to a value that is no
// struct each identify a socket; a nil channel, a nil pointer, a pointer to a
// zero-size value and a value wrapping no listener identify none; a wrapper
// that holds itself is cut off after maxUnwrap steps with the identity of its
// own address.
func TestOf_ListenerShapes(t *testing.T) {
	ch := make(chanListener)
	chID, ok := Of(ch)
	if !ok {
		t.Fatal("Of(channel listener) found no socket")
	}
	if again, _ := Of(ch); again != chID {
		t.Fatal("Of(channel listener) differs between two calls")
	}
	n := intListener(1)
	if _, ok := Of(&n); !ok {
		t.Fatal("Of(pointer to an int listener) found no socket")
	}
	loop := &loopListener{}
	loop.Listener = loop
	loopID, ok := Of(loop)
	if !ok {
		t.Fatal("Of(a wrapper that holds itself) found no socket")
	}
	if self, _ := Of(&funcWrapped{Listener: loop}); self != loopID {
		t.Fatal("Of(a wrapper around a self-holding wrapper) is not the self-holding wrapper's ID")
	}
	for name, ln := range map[string]net.Listener{
		"nil channel":          chanListener(nil),
		"nil pointer":          (*intListener)(nil),
		"zero-size pointer":    &zeroListener{},
		"value wrapping none":  valueListener{n: 1},
		"wrapper of nil field": funcWrapped{},
	} {
		if _, ok := Of(ln); ok {
			t.Fatalf("Of(%s) found a socket", name)
		}
	}
}

// TestClosed_RemembersEveryNotedListener: Closed keeps every listener noted
// -- the first one is still recorded after a second is noted -- and matches
// it through a wrapper, while a listener never noted is not recorded.
func TestClosed_RemembersEveryNotedListener(t *testing.T) {
	a, b, fresh := listen(t), listen(t), listen(t)
	var closed Closed
	closed.Note(funcWrapped{Listener: a, hook: func() {}})
	closed.Note(b)
	closed.Note(b)
	for name, ln := range map[string]net.Listener{
		"A, noted first":   a,
		"B, noted second":  b,
		"A inside wrapper": &funcWrapped{Listener: a},
		"B inside wrapper": funcWrapped{Listener: b, hook: func() {}},
	} {
		if !closed.Has(ln) {
			t.Fatalf("Has(%s) = false after it was noted", name)
		}
	}
	if closed.Has(fresh) {
		t.Fatal("Has(a listener never noted) = true")
	}
	if closed.Has(pairWrapped{Listener: a, other: b}) {
		t.Fatal("Has(a wrapper of two listeners) = true")
	}
	if n := len(closed.ids); n != 2 {
		t.Fatalf("Closed holds %d records after noting A once and B twice, want 2", n)
	}
}

// TestClosed_UnidentifiableListenerIsNeverRecorded: a listener Of finds no
// socket in is not recorded by Note, and Has never reports one, so a closed
// record refuses only on positive evidence.
func TestClosed_UnidentifiableListenerIsNeverRecorded(t *testing.T) {
	var closed Closed
	closed.Note(valueListener{n: 1})
	if n := len(closed.ids); n != 0 {
		t.Fatalf("Note of an unidentifiable listener recorded %d entries", n)
	}
	if closed.Has(valueListener{n: 1}) {
		t.Fatal("Has(an unidentifiable listener) = true")
	}
}

// noteHeapListener notes a listener nothing else references.
func noteHeapListener(c *Closed) {
	c.Note(&heapListener{ref: new(int)})
}

// TestClosed_DropsReclaimedListeners: once the collector reclaims a noted
// listener, its record matches nothing and the next lookup drops it, so the
// record does not grow with listeners nobody holds any more.
func TestClosed_DropsReclaimedListeners(t *testing.T) {
	var closed Closed
	kept := &heapListener{ref: new(int)}
	closed.Note(kept)
	noteHeapListener(&closed)
	if n := len(closed.ids); n != 2 {
		t.Fatalf("Closed holds %d records after two notes, want 2", n)
	}
	probe := listen(t)
	for range 10 {
		runtime.GC()
		closed.Has(probe)
		if len(closed.ids) == 1 {
			break
		}
	}
	if n := len(closed.ids); n != 1 {
		t.Fatalf("Closed holds %d records after the unreferenced listener was reclaimed, want 1", n)
	}
	if !closed.Has(kept) {
		t.Fatal("the listener still referenced lost its record")
	}
	runtime.KeepAlive(kept)
}
