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
