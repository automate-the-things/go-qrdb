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

package methodrulecheck

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

// TestMarkChecked: with no marking function installed (pkg/auth/middleware
// not linked) MarkChecked panics rather than leave a middleware unmarked;
// once installed it hands the middleware to it.
func TestMarkChecked(t *testing.T) {
	saved := markChecked
	t.Cleanup(func() { markChecked = saved })

	markChecked = nil
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("MarkChecked with no marking function installed did not panic")
			}
		}()
		MarkChecked("mw")
	}()

	var got any
	want := ratelimit.NewRegistry()
	SetMarkChecked(func(mw any) *ratelimit.Registry { got = mw; return want })
	if limits := MarkChecked("mw"); limits != want {
		t.Fatalf("MarkChecked returned %p, want the marking function's registry %p", limits, want)
	}
	if got != "mw" {
		t.Fatalf("the marking function was handed %v, want mw", got)
	}
}

// TestHold: with no holding function installed Hold panics rather than leave
// the checked rules unpinned; once installed it hands the middleware to it and
// returns its answer.
func TestHold(t *testing.T) {
	saved := hold
	t.Cleanup(func() { hold = saved })

	hold = nil
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("Hold with no holding function installed did not panic")
			}
		}()
		Hold("mw")
	}()

	var got any
	released := false
	SetHold(func(mw any) (map[string]ratelimit.Policy, bool, func()) {
		got = mw
		return map[string]ratelimit.Policy{"/a.B/C": {RatePerSecond: 1, Burst: 1}}, true, func() { released = true }
	})
	rules, limited, release := Hold("mw")
	release()
	if got != "mw" || len(rules) != 1 || !limited || !released {
		t.Fatalf("Hold handed on %v and returned %v, %v, released %v", got, rules, limited, released)
	}
}
