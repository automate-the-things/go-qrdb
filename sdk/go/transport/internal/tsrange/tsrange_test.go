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

package tsrange

import (
	"math"
	"testing"
)

func TestNeedsExactBounds(t *testing.T) {
	for _, tc := range []struct {
		name       string
		start, end *int64
		want       bool
	}{
		{name: "no bounds"},
		{name: "start at 0", start: new(int64(0))},
		{name: "start after", start: new(int64(1))},
		{name: "end after", end: new(int64(1))},
		{name: "both after", start: new(int64(1)), end: new(int64(math.MaxInt64))},
		{name: "start before", start: new(int64(-1)), want: true},
		{name: "start before, end after", start: new(int64(math.MinInt64)), end: new(int64(1)), want: true},
		{name: "end at 0", end: new(int64(0)), want: true},
		{name: "end before", end: new(int64(-1)), want: true},
		{name: "both at 0", start: new(int64(0)), end: new(int64(0)), want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := NeedsExactBounds(tc.start, tc.end); got != tc.want {
				t.Fatalf("NeedsExactBounds = %v, want %v", got, tc.want)
			}
		})
	}
}
