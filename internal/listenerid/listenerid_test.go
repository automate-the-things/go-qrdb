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
