// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lock

import (
	"testing"
)

func TestRangePage_Holds(t *testing.T) {
	bounded := RangePage{
		MinModRevision:    10,
		MaxModRevision:    20,
		MinCreateRevision: 5,
		MaxCreateRevision: 15,
	}
	tests := []struct {
		name      string
		page      RangePage
		mod, crev int64
		want      bool
	}{
		{name: "no bounds", page: RangePage{}, mod: 1, crev: 1, want: true},
		{name: "no bounds with limit", page: RangePage{Limit: 3}, mod: 100, crev: 100, want: true},
		{name: "below min mod", page: RangePage{MinModRevision: 10}, mod: 9, crev: 1, want: false},
		{name: "on min mod", page: RangePage{MinModRevision: 10}, mod: 10, crev: 1, want: true},
		{name: "above max mod", page: RangePage{MaxModRevision: 20}, mod: 21, crev: 1, want: false},
		{name: "on max mod", page: RangePage{MaxModRevision: 20}, mod: 20, crev: 1, want: true},
		{name: "below min create", page: RangePage{MinCreateRevision: 5}, mod: 1, crev: 4, want: false},
		{name: "on min create", page: RangePage{MinCreateRevision: 5}, mod: 1, crev: 5, want: true},
		{name: "above max create", page: RangePage{MaxCreateRevision: 15}, mod: 1, crev: 16, want: false},
		{name: "on max create", page: RangePage{MaxCreateRevision: 15}, mod: 1, crev: 15, want: true},
		{name: "inside all bounds", page: bounded, mod: 15, crev: 10, want: true},
		{name: "all bounds, mod below", page: bounded, mod: 9, crev: 10, want: false},
		{name: "all bounds, mod above", page: bounded, mod: 21, crev: 10, want: false},
		{name: "all bounds, create below", page: bounded, mod: 15, crev: 4, want: false},
		{name: "all bounds, create above", page: bounded, mod: 15, crev: 16, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := tt.page
			if got := p.Holds(tt.mod, tt.crev); got != tt.want {
				t.Errorf("Holds(%d, %d) = %v, want %v", tt.mod, tt.crev, got, tt.want)
			}
		})
	}
}

func TestWithPage_SetsCopyOfPage(t *testing.T) {
	page := RangePage{
		Limit:             4,
		MinModRevision:    1,
		MaxModRevision:    2,
		MinCreateRevision: 3,
		MaxCreateRevision: 4,
	}
	want := page
	ro := ApplyRangeOptions([]RangeOption{WithPage(page)})
	if ro.Page == nil {
		t.Fatal("Page = nil, want set")
	}
	page.Limit = 99
	page.MinModRevision = 99
	page.MaxCreateRevision = 99
	if *ro.Page != want {
		t.Errorf("Page = %+v, want %+v (caller's later change must not leak)", *ro.Page, want)
	}
}

func TestApplyRangeOptions_WithoutPage_LeavesPageNil(t *testing.T) {
	ro := ApplyRangeOptions([]RangeOption{WithLimit(5)})
	if ro.Page != nil {
		t.Errorf("Page = %+v, want nil", *ro.Page)
	}
	if ro := ApplyRangeOptions(nil); ro.Page != nil {
		t.Errorf("Page = %+v, want nil with no options", *ro.Page)
	}
}

func TestWithMaxResultBytes_SetsBound(t *testing.T) {
	ro := ApplyRangeOptions([]RangeOption{WithMaxResultBytes(4096)})
	if ro.MaxResultBytes != 4096 {
		t.Errorf("MaxResultBytes = %d, want 4096", ro.MaxResultBytes)
	}
	if ro := ApplyRangeOptions(nil); ro.MaxResultBytes != 0 {
		t.Errorf("MaxResultBytes = %d, want 0 with no options", ro.MaxResultBytes)
	}
}

func TestRecordKey_IsLockKey(t *testing.T) {
	if got, want := RecordKey("jobs/a"), lockKeyPrefix+"jobs/a"; got != want {
		t.Errorf("RecordKey = %q, want %q", got, want)
	}
	if got := RecordKey("jobs/a"); got != lockKey("jobs/a") {
		t.Errorf("RecordKey = %q, want lockKey's %q", got, lockKey("jobs/a"))
	}
}
