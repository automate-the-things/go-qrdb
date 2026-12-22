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

package secret

import (
	"reflect"
	"testing"
)

// shapeEmbedded is embedded in one local type and held as a named field of
// another, so the two differ only in the embedding of that field.
type shapeEmbedded int

// TestCompareMapKeys_SameNameShapeOrder pins each step by which
// compareTypeShapes orders two distinct same-named types: kind, number of
// fields, embedding, tag, a field's own type, and an array's element type.
// Each pair is ordered first-before-second and the reverse is its negation.
func TestCompareMapKeys_SameNameShapeOrder(t *testing.T) {
	cases := []struct {
		name          string
		first, second any
	}{
		{
			"kind",
			func() any { type local int; return local(9) }(),
			func() any { type local string; return local("") }(),
		},
		{
			"field count",
			func() any { type local struct{ A int }; return local{9} }(),
			func() any { type local struct{ A, B int }; return local{0, 0} }(),
		},
		{
			"named field before embedded",
			func() any { type local struct{ shapeEmbedded shapeEmbedded }; return local{9} }(),
			func() any { type local struct{ shapeEmbedded }; return local{0} }(),
		},
		{
			"tag",
			func() any {
				type local struct {
					A int `k:"a"`
				}
				return local{9}
			}(),
			func() any {
				type local struct {
					A int `k:"b"`
				}
				return local{0}
			}(),
		},
		{
			"field type",
			func() any { type local struct{ A int }; return local{9} }(),
			func() any { type local struct{ A string }; return local{""} }(),
		},
		{
			"array element type",
			func() any { type local [1]int; return local{9} }(),
			func() any { type local [1]string; return local{""} }(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := ifaceValue(tc.first), ifaceValue(tc.second)
			if got := compareMapKeys(a, b); got != -1 {
				t.Fatalf("compareMapKeys(%T, %T) = %d, want -1", tc.first, tc.second, got)
			}
			if got := compareMapKeys(b, a); got != 1 {
				t.Fatalf("compareMapKeys(%T, %T) = %d, want 1", tc.second, tc.first, got)
			}
		})
	}
}

// TestCompareSameTypeKeys_Slices pins that slices are compared by their own
// header, never by their elements: data address first, then length, then
// capacity.
func TestCompareSameTypeKeys_Slices(t *testing.T) {
	backing := make([]int, 4, 8)
	cases := []struct {
		name string
		a, b []int
		want int
	}{
		{"equal header", backing[:2], backing[:2], 0},
		{"shorter first", backing[:2], backing[:3], -1},
		{"longer after", backing[:3], backing[:2], 1},
		{"smaller capacity first", backing[:2:3], backing[:2], -1},
		{"larger capacity after", backing[:2], backing[:2:3], 1},
		{"lower address first", backing[0:2], backing[1:3], -1},
		{"higher address after", backing[1:3], backing[0:2], 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compareSameTypeKeys(reflect.ValueOf(tc.a), reflect.ValueOf(tc.b)); got != tc.want {
				t.Fatalf("compareSameTypeKeys = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestCompareMapKeys_NestedInterfaceDefersTypeIdentity pins that a nested
// interface holding distinct same-named types with equal contents does not
// decide the order of two keys that differ in a later field: the later field
// does, whichever descriptor addresses the build gave the types. Only keys
// equal in every part are then ordered by type identity, antisymmetrically.
func TestCompareMapKeys_NestedInterfaceDefersTypeIdentity(t *testing.T) {
	outers := []func(i any, n int) any{
		func(i any, n int) any {
			type outer struct {
				I any
				N int
			}
			return outer{i, n}
		},
		func(i any, n int) any {
			type outer struct {
				I any
				N int
			}
			return outer{i, n}
		},
	}
	inners := []any{
		func() any { type inner string; return inner("x") }(),
		func() any { type inner string; return inner("x") }(),
	}
	for _, oa := range outers {
		for _, ob := range outers {
			for _, ia := range inners {
				for _, ib := range inners {
					a, b := ifaceValue(oa(ia, 1)), ifaceValue(ob(ib, 2))
					if got := compareMapKeys(a, b); got != -1 {
						t.Fatalf("compareMapKeys(N=1, N=2) = %d, want -1", got)
					}
					if got := compareMapKeys(b, a); got != 1 {
						t.Fatalf("compareMapKeys(N=2, N=1) = %d, want 1", got)
					}
				}
			}
		}
	}
	a, b := ifaceValue(outers[0](inners[0], 1)), ifaceValue(outers[0](inners[1], 1))
	ab, ba := compareMapKeys(a, b), compareMapKeys(b, a)
	if ab == 0 || ab != -ba {
		t.Fatalf("keys differing only in a nested type: compare = %d and %d, want nonzero and opposite", ab, ba)
	}
	if got := compareMapKeys(a, ifaceValue(outers[0](inners[0], 1))); got != 0 {
		t.Fatalf("equal keys compare %d, want 0", got)
	}
}
