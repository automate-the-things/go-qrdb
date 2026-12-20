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
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
)

// ifaceValue returns v as a reflect.Value of Kind Interface, the form a key
// of a map[any]T takes when the walker reads it.
func ifaceValue(v any) reflect.Value {
	return reflect.ValueOf([]any{v}).Index(0)
}

type reflexiveKey struct {
	Name string
	F    float64
}

// TestMapKeyIsReflexive pins which keys the walker can find again by lookup:
// any key holding a NaN, directly, behind an interface, in a complex part, a
// struct field or an array element, is not reflexive.
func TestMapKeyIsReflexive(t *testing.T) {
	nan := math.NaN()
	cases := []struct {
		name string
		key  reflect.Value
		want bool
	}{
		{"nil interface", ifaceValue(nil), true},
		{"interface holding NaN", ifaceValue(nan), false},
		{"interface holding string", ifaceValue("a"), true},
		{"float", reflect.ValueOf(1.5), true},
		{"NaN float64", reflect.ValueOf(nan), false},
		{"NaN float32", reflect.ValueOf(float32(nan)), false},
		{"complex", reflect.ValueOf(complex(1, 2)), true},
		{"complex NaN real", reflect.ValueOf(complex(nan, 2)), false},
		{"complex NaN imag", reflect.ValueOf(complex(1, nan)), false},
		{"struct", reflect.ValueOf(reflexiveKey{"a", 1}), true},
		{"struct NaN field", reflect.ValueOf(reflexiveKey{"a", nan}), false},
		{"array", reflect.ValueOf([2]float64{1, 2}), true},
		{"array NaN element", reflect.ValueOf([2]float64{1, nan}), false},
		{"string", reflect.ValueOf("k"), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := mapKeyIsReflexive(tc.key); got != tc.want {
				t.Fatalf("mapKeyIsReflexive = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestCompareMapKeys pins the total order the walker visits map entries in:
// keys of different dynamic types order by type name, two nil interfaces are
// equal, and same-type keys order by value.
func TestCompareMapKeys(t *testing.T) {
	cases := []struct {
		name string
		a, b reflect.Value
		want int
	}{
		{"both nil interface", ifaceValue(nil), ifaceValue(nil), 0},
		{"nil after a builtin type, whose name has no package path", ifaceValue(nil), ifaceValue("a"), 1},
		{"int before string by type name", ifaceValue(1), ifaceValue("a"), -1},
		{"string after int by type name", ifaceValue("a"), ifaceValue(1), 1},
		{"same type by value", ifaceValue(1), ifaceValue(2), -1},
		{"equal values", ifaceValue("x"), ifaceValue("x"), 0},
		{"struct by value", reflect.ValueOf(reflexiveKey{"a", 1}), reflect.ValueOf(reflexiveKey{"b", 1}), -1},
		{"equal structs", reflect.ValueOf(reflexiveKey{"a", 1}), reflect.ValueOf(reflexiveKey{"a", 1}), 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compareMapKeys(tc.a, tc.b); got != tc.want {
				t.Fatalf("compareMapKeys = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestCompareSameTypeKeys drives every kind compareSameTypeKeys orders.
func TestCompareSameTypeKeys(t *testing.T) {
	cases := []struct {
		name string
		a, b any
		want int
	}{
		{"int less", int8(-1), int8(1), -1},
		{"int greater", int64(5), int64(4), 1},
		{"uint less", uint16(1), uint16(2), -1},
		{"uintptr equal", uintptr(3), uintptr(3), 0},
		{"float less", 1.0, 2.0, -1},
		{"float32 equal", float32(2), float32(2), 0},
		{"complex real decides", complex(1, 9), complex(2, 0), -1},
		{"complex imag decides", complex(1, 3), complex(1, 2), 1},
		{"complex equal", complex64(complex(1, 2)), complex64(complex(1, 2)), 0},
		{"string", "b", "a", 1},
		{"bool equal", true, true, 0},
		{"bool false before true", false, true, -1},
		{"bool true after false", true, false, 1},
		{"struct field by field", reflexiveKey{"a", 2}, reflexiveKey{"a", 1}, 1},
		{"struct equal", reflexiveKey{"a", 1}, reflexiveKey{"a", 1}, 0},
		{"array element by element", [2]int{1, 3}, [2]int{1, 2}, 1},
		{"array equal", [1]int{1}, [1]int{1}, 0},
		{"interface field by its dynamic value", struct{ V any }{1}, struct{ V any }{2}, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compareSameTypeKeys(reflect.ValueOf(tc.a), reflect.ValueOf(tc.b)); got != tc.want {
				t.Fatalf("compareSameTypeKeys(%v, %v) = %d, want %d", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

// TestCompareSameTypeKeys_IdentityKinds pins that pointer and channel keys
// order by identity, never by what they point to: two pointers to equal
// structs format alike and must still compare unequal (#2670 review finding 2).
func TestCompareSameTypeKeys_IdentityKinds(t *testing.T) {
	p1, p2 := &reflexiveKey{"a", 1}, &reflexiveKey{"a", 1}
	if fmt.Sprintf("%#v", p1) != fmt.Sprintf("%#v", p2) {
		t.Fatal("precondition: the two pointers must format alike")
	}
	a, b := reflect.ValueOf(p1), reflect.ValueOf(p2)
	want := 1
	if a.Pointer() < b.Pointer() {
		want = -1
	}
	if got := compareMapKeys(a, b); got != want {
		t.Fatalf("compareMapKeys(p1, p2) = %d, want %d", got, want)
	}
	if got := compareMapKeys(b, a); got != -want {
		t.Fatalf("compareMapKeys(p2, p1) = %d, want %d", got, -want)
	}
	if got := compareMapKeys(a, a); got != 0 {
		t.Fatalf("compareMapKeys(p1, p1) = %d, want 0", got)
	}
	c1, c2 := make(chan int), make(chan int)
	if got := compareSameTypeKeys(reflect.ValueOf(c1), reflect.ValueOf(c2)); got == 0 {
		t.Fatal("two distinct channels compare equal")
	}
}

// TestCompareMapEntries_IndistinguishableKeysOrderByValue pins that entries
// under NaN keys with the same bits, which no key comparison tells apart, are
// ordered by their values.
func TestCompareMapEntries_IndistinguishableKeysOrderByValue(t *testing.T) {
	nan := reflect.ValueOf(math.NaN())
	a := mapEntry{key: nan, val: reflect.ValueOf("a")}
	b := mapEntry{key: nan, val: reflect.ValueOf("b")}
	if got := compareMapEntries(a, b); got != -1 {
		t.Fatalf("compareMapEntries(a, b) = %d, want -1", got)
	}
	if got := compareMapEntries(b, a); got != 1 {
		t.Fatalf("compareMapEntries(b, a) = %d, want 1", got)
	}
	if got := compareMapEntries(a, a); got != 0 {
		t.Fatalf("compareMapEntries(a, a) = %d, want 0", got)
	}
	one := mapEntry{key: reflect.ValueOf(1.0), val: reflect.ValueOf("z")}
	if got := compareMapEntries(a, one); got != -1 {
		t.Fatalf("compareMapEntries(NaN, 1) = %d, want -1: keys decide before values", got)
	}
}

// TestCompareMapKeys_SameNameDistinctTypes pins that keys of two distinct types
// sharing a package path and name are told apart by type identity: they never
// compare equal, and the order between them is consistent both ways.
func TestCompareMapKeys_SameNameDistinctTypes(t *testing.T) {
	a := func() any { type local struct{ A int }; return local{1} }()
	b := func() any { type local struct{ B string }; return local{"x"} }()
	ab := compareMapKeys(ifaceValue(a), ifaceValue(b))
	if ab == 0 {
		t.Fatal("compareMapKeys = 0, want the distinct types told apart")
	}
	if ba := compareMapKeys(ifaceValue(b), ifaceValue(a)); ba != -ab {
		t.Fatalf("compareMapKeys(b, a) = %d, want %d", ba, -ab)
	}
	if got := compareMapKeys(ifaceValue(a), ifaceValue(a)); got != 0 {
		t.Fatalf("compareMapKeys(a, a) = %d, want 0", got)
	}
}

// TestCompareMapEntries_SameNameDistinctKeyTypesIgnoreValues pins that entries
// whose keys are of distinct same-named types are ordered by the key types
// alone: swapping their values does not move them.
func TestCompareMapEntries_SameNameDistinctKeyTypesIgnoreValues(t *testing.T) {
	ka := ifaceValue(func() any { type local struct{ A int }; return local{1} }())
	kb := ifaceValue(func() any { type local struct{ B string }; return local{"x"} }())
	before := compareMapEntries(mapEntry{key: ka, val: reflect.ValueOf("z")}, mapEntry{key: kb, val: reflect.ValueOf("a")})
	after := compareMapEntries(mapEntry{key: ka, val: reflect.ValueOf("a")}, mapEntry{key: kb, val: reflect.ValueOf("z")})
	if before == 0 || before != after {
		t.Fatalf("order = %d with one pair of values and %d with them swapped, want one nonzero order", before, after)
	}
}


// TestCompareMapKeys_SameNameDistinctShapesByShape pins that two distinct
// same-named types of different shapes are ordered by their shape (field A
// before field B), never by the address of their type descriptors.
func TestCompareMapKeys_SameNameDistinctShapesByShape(t *testing.T) {
	b := ifaceValue(func() any { type local struct{ B int }; return local{0} }())
	a := ifaceValue(func() any { type local struct{ A int }; return local{9} }())
	if got := compareMapKeys(a, b); got != -1 {
		t.Fatalf("compareMapKeys(A, B) = %d, want -1", got)
	}
	short := ifaceValue(func() any { type local [1]int; return local{9} }())
	long := ifaceValue(func() any { type local [2]int; return local{0, 0} }())
	if got := compareMapKeys(long, short); got != 1 {
		t.Fatalf("compareMapKeys([2]int, [1]int) = %d, want 1", got)
	}
}

// TestCompareMapKeys_SameNameSameShapeByContent pins that keys of two distinct
// same-named types of one shape are ordered by their contents whichever type
// holds which content, and by type identity only when the contents are equal.
func TestCompareMapKeys_SameNameSameShapeByContent(t *testing.T) {
	mkA := func(s string) reflect.Value { type key string; return ifaceValue(key(s)) }
	mkB := func(s string) reflect.Value { type key string; return ifaceValue(key(s)) }
	if got := compareMapKeys(mkA("a"), mkB("b")); got != -1 {
		t.Fatalf("compareMapKeys(A(a), B(b)) = %d, want -1", got)
	}
	if got := compareMapKeys(mkB("a"), mkA("b")); got != -1 {
		t.Fatalf("compareMapKeys(B(a), A(b)) = %d, want -1", got)
	}
	ab := compareMapKeys(mkA("x"), mkB("x"))
	if ab == 0 || compareMapKeys(mkB("x"), mkA("x")) != -ab {
		t.Fatalf("equal contents of distinct types: order %d, want nonzero and antisymmetric", ab)
	}
}

type tiedHolder struct{ S string }

// TestCompareMapEntries_TiedKeysIgnoreWhatResolutionChanges pins that entries
// under indistinguishable keys are ordered by what the entries themselves
// hold, not by what their values point at: resolution fills pointees in, so
// rewriting them must not reorder the entries.
func TestCompareMapEntries_TiedKeysIgnoreWhatResolutionChanges(t *testing.T) {
	nan := reflect.ValueOf(math.NaN())
	pa, pb := &tiedHolder{S: "z"}, &tiedHolder{S: "a"}
	a := mapEntry{key: nan, val: reflect.ValueOf(pa)}
	b := mapEntry{key: nan, val: reflect.ValueOf(pb)}
	before := compareMapEntries(a, b)
	pa.S, pb.S = "a", "z"
	after := compareMapEntries(a, b)
	if before == 0 || before != after {
		t.Fatalf("order = %d before the pointees changed and %d after, want one nonzero order", before, after)
	}
	if got := compareMapEntries(b, a); got != -after {
		t.Fatalf("compareMapEntries(b, a) = %d, want %d", got, -after)
	}
}

// TestCompareFloats pins that NaNs order among themselves by their bits, so
// two distinct NaN keys get a stable position, and that a NaN orders before
// every number.
func TestCompareFloats(t *testing.T) {
	nan1 := math.Float64frombits(0x7ff8000000000001)
	nan2 := math.Float64frombits(0x7ff8000000000002)
	cases := []struct {
		name string
		a, b float64
		want int
	}{
		{"less", 1, 2, -1},
		{"greater", 3, 2, 1},
		{"equal", 2, 2, 0},
		{"NaN before number", nan1, 0, -1},
		{"NaN by bits less", nan1, nan2, -1},
		{"NaN by bits greater", nan2, nan1, 1},
		{"same NaN", nan1, nan1, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compareFloats(tc.a, tc.b); got != tc.want {
				t.Fatalf("compareFloats = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestResolverFailureCategory pins that an outcome keeps only the category of
// a resolver failure, never the resolver's own text.
func TestResolverFailureCategory(t *testing.T) {
	const detail = "resolver-private-detail"
	t.Run("invalid URI", func(t *testing.T) {
		got := resolverFailureCategory("vault", fmt.Errorf("wrap: %w", &InvalidSecretURIError{Raw: detail}))
		var invalid *InvalidSecretURIError
		if !errors.As(got, &invalid) || invalid.Raw != "" {
			t.Fatalf("got %#v, want an empty *InvalidSecretURIError", got)
		}
	})
	t.Run("not found", func(t *testing.T) {
		got := resolverFailureCategory("vault", fmt.Errorf("wrap: %w", &SecretNotFoundError{Scheme: "other", Name: detail}))
		var notFound *SecretNotFoundError
		if !errors.As(got, &notFound) || notFound.Scheme != "vault" || notFound.Name != "" {
			t.Fatalf("got %#v, want *SecretNotFoundError{Scheme: vault}", got)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		got := resolverFailureCategory("vault", fmt.Errorf("%s: %w", detail, context.Canceled))
		if got != context.Canceled {
			t.Fatalf("got %v, want context.Canceled itself", got)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		got := resolverFailureCategory("vault", fmt.Errorf("%s: %w", detail, context.DeadlineExceeded))
		if got != context.DeadlineExceeded {
			t.Fatalf("got %v, want context.DeadlineExceeded itself", got)
		}
	})
	t.Run("other withheld", func(t *testing.T) {
		got := resolverFailureCategory("vault", errors.New(detail))
		if got != errResolverDetailWithheld {
			t.Fatalf("got %v, want errResolverDetailWithheld", got)
		}
	})
}

// TestMaxDepthExceededError_Error pins the message names the path.
func TestMaxDepthExceededError_Error(t *testing.T) {
	e := &MaxDepthExceededError{Path: "a.b.c"}
	if got, want := e.Error(), "secret: processor: max walk depth exceeded at a.b.c"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
