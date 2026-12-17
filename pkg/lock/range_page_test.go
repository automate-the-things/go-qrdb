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

import "testing"

func TestRangePage_Holds(t *testing.T) {
	all := RangePage{MinModRevision: 10, MaxModRevision: 20, MinCreateRevision: 5, MaxCreateRevision: 8}
	cases := []struct {
		name        string
		page        RangePage
		mod, create int64
		want        bool
	}{
		{"zero bounds are unbounded, low", RangePage{}, 1, 1, true},
		{"zero bounds are unbounded, high", RangePage{}, 1 << 40, 1 << 40, true},
		{"limit alone bounds nothing", RangePage{Limit: 1}, 99, 99, true},

		{"min mod inside", RangePage{MinModRevision: 10}, 10, 1, true},
		{"min mod below", RangePage{MinModRevision: 10}, 9, 1, false},
		{"min mod above", RangePage{MinModRevision: 10}, 11, 1, true},

		{"max mod inside", RangePage{MaxModRevision: 20}, 20, 1, true},
		{"max mod below", RangePage{MaxModRevision: 20}, 19, 1, true},
		{"max mod above", RangePage{MaxModRevision: 20}, 21, 1, false},

		{"min create inside", RangePage{MinCreateRevision: 5}, 1, 5, true},
		{"min create below", RangePage{MinCreateRevision: 5}, 1, 4, false},
		{"min create above", RangePage{MinCreateRevision: 5}, 1, 6, true},

		{"max create inside", RangePage{MaxCreateRevision: 8}, 1, 8, true},
		{"max create below", RangePage{MaxCreateRevision: 8}, 1, 7, true},
		{"max create above", RangePage{MaxCreateRevision: 8}, 1, 9, false},

		{"all bounds inside", all, 15, 6, true},
		{"all bounds at lower edges", all, 10, 5, true},
		{"all bounds at upper edges", all, 20, 8, true},
		{"all bounds mod below", all, 9, 6, false},
		{"all bounds mod above", all, 21, 6, false},
		{"all bounds create below", all, 15, 4, false},
		{"all bounds create above", all, 15, 9, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			page := tc.page
			if got := page.Holds(tc.mod, tc.create); got != tc.want {
				t.Fatalf("%+v.Holds(%d, %d) = %v, want %v", tc.page, tc.mod, tc.create, got, tc.want)
			}
		})
	}
}

func TestWithPage_SetsACopyOfThePage(t *testing.T) {
	page := RangePage{Limit: 3, MinModRevision: 1, MaxModRevision: 2, MinCreateRevision: 3, MaxCreateRevision: 4}
	want := page
	opt := WithPage(page)

	page.Limit = 99
	page.MaxModRevision = 99

	var o RangeOptions
	opt(&o)
	if o.Page == nil {
		t.Fatal("WithPage left RangeOptions.Page nil")
	}
	if *o.Page != want {
		t.Fatalf("RangeOptions.Page = %+v, want %+v", *o.Page, want)
	}
	if o.Page == &page {
		t.Fatal("RangeOptions.Page points at the caller's value")
	}
	if o.Limit != 0 || o.Revision != 0 || o.CountOnly || o.KeysOnly || o.MaxResultBytes != 0 {
		t.Fatalf("WithPage changed fields other than Page: %+v", o)
	}
}

func TestWithMaxResultBytes_SetsTheBound(t *testing.T) {
	var o RangeOptions
	WithMaxResultBytes(4096)(&o)
	if o.MaxResultBytes != 4096 {
		t.Fatalf("RangeOptions.MaxResultBytes = %d, want 4096", o.MaxResultBytes)
	}
}

func TestRecordKey_IsTheLockersInternalKey(t *testing.T) {
	if got, want := RecordKey("res"), lockKey("res"); got != want {
		t.Fatalf("RecordKey(%q) = %q, want %q", "res", got, want)
	}
	if got := userKey(RecordKey("res")); got != "res" {
		t.Fatalf("userKey(RecordKey(%q)) = %q, want %q", "res", got, "res")
	}
}
