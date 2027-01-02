// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
	SetMarkChecked(func(mw any) (*ratelimit.Registry, bool) { got = mw; return want, true })
	if limits, limited := MarkChecked("mw"); limits != want || !limited {
		t.Fatalf("MarkChecked returned %p, %v, want the marking function's answer %p, true", limits, limited, want)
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
