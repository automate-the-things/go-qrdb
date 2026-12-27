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
	SetMarkChecked(func(mw any) *ratelimit.Registry { got = mw; return want })
	if limits := MarkChecked("mw"); limits != want {
		t.Fatalf("MarkChecked returned %p, want the marking function's registry %p", limits, want)
	}
	if got != "mw" {
		t.Fatalf("the marking function was handed %v, want mw", got)
	}
}
