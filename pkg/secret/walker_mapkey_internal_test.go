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
		{"struct falls back to %v", reflexiveKey{"a", 2}, reflexiveKey{"a", 1}, 1},
		{"array falls back to %v", [1]int{1}, [1]int{2}, -1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compareSameTypeKeys(reflect.ValueOf(tc.a), reflect.ValueOf(tc.b)); got != tc.want {
				t.Fatalf("compareSameTypeKeys(%v, %v) = %d, want %d", tc.a, tc.b, got, tc.want)
			}
		})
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
