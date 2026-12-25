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

package planner_test

import (
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/planner"
)

// numericEntity exercises every integer and float width that values compare by.
type numericEntity struct {
	VInt    int
	VInt8   int8
	VInt16  int16
	VInt32  int32
	VInt64  int64
	VUint   uint
	VUint8  uint8
	VUint16 uint16
	VUint32 uint32
	VUint64 uint64
	VF32    float32
	VF64    float64
}

func newNumericEvaluator(t *testing.T) *planner.EntityEvaluator {
	t.Helper()
	ev, err := planner.NewEntityEvaluator(reflect.TypeOf(numericEntity{}))
	if err != nil {
		t.Fatalf("NewEntityEvaluator: %v", err)
	}
	return ev
}

// TestCompareValuesNumericWidths exercises every numeric type that values
// compare by, by feeding them through the OpGt predicate path.
func TestCompareValuesNumericWidths(t *testing.T) {
	ev := newNumericEvaluator(t)

	entity := numericEntity{
		VInt:    10,
		VInt8:   10,
		VInt16:  10,
		VInt32:  10,
		VInt64:  10,
		VUint:   10,
		VUint8:  10,
		VUint16: 10,
		VUint32: 10,
		VUint64: 10,
		VF32:    10.0,
		VF64:    10.0,
	}

	tests := []struct {
		field string
		value interface{} // the comparison value; entity field is 10, value is 5 → should match OpGt
	}{
		{"VInt", int(5)},
		{"VInt8", int8(5)},
		{"VInt16", int16(5)},
		{"VInt32", int32(5)},
		{"VInt64", int64(5)},
		{"VUint", uint(5)},
		{"VUint8", uint8(5)},
		{"VUint16", uint16(5)},
		{"VUint32", uint32(5)},
		{"VUint64", uint64(5)},
		{"VF32", float32(5.0)},
		{"VF64", float64(5.0)},
	}

	for _, tc := range tests {
		t.Run(tc.field, func(t *testing.T) {
			pred := planner.Predicate{Field: tc.field, Op: planner.OpGt, Value: tc.value}
			if !ev.Matches(entity, []planner.Predicate{pred}) {
				t.Errorf("%s: expected entity value 10 > %v to be true", tc.field, tc.value)
			}
		})
	}
}

// TestCompareValuesExact proves numbers compare by value across Go types, with
// no rounding, and that a number is never equal to a value that is not one.
func TestCompareValuesExact(t *testing.T) {
	type level int
	type record struct {
		Int   int64
		Uint  uint64
		Float float64
		NaN   float64
		Level level
		Text  string
	}
	ev, err := planner.NewEntityEvaluator(reflect.TypeOf(record{}))
	if err != nil {
		t.Fatalf("NewEntityEvaluator: %v", err)
	}
	entity := record{
		Int:   1<<53 + 1,
		Uint:  math.MaxUint64,
		Float: 1 << 53,
		NaN:   math.NaN(),
		Level: 3,
		Text:  "3",
	}

	tests := []struct {
		name  string
		field string
		op    planner.Op
		value interface{}
		want  bool
	}{
		{"int equals uint", "Int", planner.OpEq, uint64(1<<53 + 1), true},
		{"int above 2^53 differs from float", "Int", planner.OpEq, float64(1 << 53), false},
		{"int above 2^53 is greater than float", "Int", planner.OpGt, float64(1 << 53), true},
		{"float is less than int above 2^53", "Float", planner.OpLt, int64(1<<53 + 1), true},
		{"max uint64 is not -1", "Uint", planner.OpEq, int64(-1), false},
		{"max uint64 is greater than -1", "Uint", planner.OpGt, int64(-1), true},
		{"named type equals int", "Level", planner.OpEq, 3, true},
		{"infinity is above every integer", "Uint", planner.OpLt, math.Inf(1), true},
		{"NaN equals nothing", "NaN", planner.OpEq, math.NaN(), false},
		{"NaN is not below a number", "NaN", planner.OpLt, 1, false},
		{"text is not a number", "Text", planner.OpEq, 3, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pred := planner.Predicate{Field: tc.field, Op: tc.op, Value: tc.value}
			if got := ev.Matches(entity, []planner.Predicate{pred}); got != tc.want {
				t.Errorf("%s %v %v = %v, want %v", tc.field, tc.op, tc.value, got, tc.want)
			}
		})
	}
}

// TestCompareValuesIncomparableTypes verifies that comparing two incompatible
// non-numeric non-string types falls back gracefully (returns no match for OpGt).
func TestCompareValuesIncomparableTypes(t *testing.T) {
	type withBool struct {
		Active bool
	}
	ev, err := planner.NewEntityEvaluator(reflect.TypeOf(withBool{}))
	if err != nil {
		t.Fatalf("NewEntityEvaluator: %v", err)
	}

	entity := withBool{Active: true}
	// bool is neither string nor numeric; compareValues reports no
	// order, so OpGt should not match.
	pred := planner.Predicate{Field: "Active", Op: planner.OpGt, Value: false}
	if ev.Matches(entity, []planner.Predicate{pred}) {
		t.Error("expected no match for incomparable bool type via OpGt")
	}
}

// TestCompareValuesOrder covers every comparing operator over times, defined
// types, and values with no order. A pair with no order matches nothing.
func TestCompareValuesOrder(t *testing.T) {
	type status string
	type point struct{ X int }
	type record struct {
		At      time.Time
		AtPtr   *time.Time
		NoTime  *time.Time
		Status  status
		Text    string
		Timeout time.Duration
		Active  bool
		Point   point
		NaN     float64
		Nothing any
	}
	ev, err := planner.NewEntityEvaluator(reflect.TypeFor[record]())
	if err != nil {
		t.Fatalf("NewEntityEvaluator: %v", err)
	}
	at := time.Date(2026, 1, 1, 12, 0, 0, 500, time.UTC)
	entity := record{
		At: at, AtPtr: &at, Status: "m", Text: "m", Timeout: time.Second,
		Active: true, Point: point{X: 1}, NaN: math.NaN(),
	}
	// One instant and its neighbours, each written at another offset. As text
	// "before" sorts after the field and "after" before it.
	same := at.In(time.FixedZone("east", 9*3600))
	before := at.Add(-time.Nanosecond).In(time.FixedZone("east", 9*3600))
	after := at.Add(time.Nanosecond).In(time.FixedZone("west", -9*3600))

	// matches lists the operators under which field and value match.
	tests := []struct {
		name    string
		field   string
		value   any
		matches []planner.Op
	}{
		{"time, same instant", "At", same, []planner.Op{planner.OpEq, planner.OpGte, planner.OpLte, planner.OpIn, planner.OpBetween}},
		{"time, earlier value", "At", before, []planner.Op{planner.OpNeq, planner.OpGt, planner.OpGte}},
		{"time, later value", "At", after, []planner.Op{planner.OpNeq, planner.OpLt, planner.OpLte}},
		{"time, pointer value", "At", &same, []planner.Op{planner.OpEq, planner.OpGte, planner.OpLte, planner.OpIn, planner.OpBetween}},
		{"time pointer, same instant", "AtPtr", same, []planner.Op{planner.OpEq, planner.OpGte, planner.OpLte, planner.OpIn, planner.OpBetween}},
		{"time pointer, earlier value", "AtPtr", before, []planner.Op{planner.OpNeq, planner.OpGt, planner.OpGte}},
		{"nil time pointer", "NoTime", at, []planner.Op{planner.OpNeq}},
		{"time and text", "At", at.Format(time.RFC3339Nano), []planner.Op{planner.OpNeq}},
		{"defined string, equal", "Status", status("m"), []planner.Op{planner.OpEq, planner.OpGte, planner.OpLte, planner.OpIn, planner.OpBetween}},
		{"defined string, equal string", "Status", "m", []planner.Op{planner.OpEq, planner.OpGte, planner.OpLte, planner.OpIn, planner.OpBetween}},
		{"defined string, lower value", "Status", status("a"), []planner.Op{planner.OpNeq, planner.OpGt, planner.OpGte}},
		{"defined string, higher value", "Status", "z", []planner.Op{planner.OpNeq, planner.OpLt, planner.OpLte}},
		{"string, equal defined string", "Text", status("m"), []planner.Op{planner.OpEq, planner.OpGte, planner.OpLte, planner.OpIn, planner.OpBetween}},
		{"defined number, equal", "Timeout", time.Second, []planner.Op{planner.OpEq, planner.OpGte, planner.OpLte, planner.OpIn, planner.OpBetween}},
		{"defined number, lower value", "Timeout", time.Millisecond, []planner.Op{planner.OpNeq, planner.OpGt, planner.OpGte}},
		{"defined number, higher value", "Timeout", time.Minute, []planner.Op{planner.OpNeq, planner.OpLt, planner.OpLte}},
		{"bool, equal", "Active", true, []planner.Op{planner.OpEq, planner.OpIn}},
		{"bool, different", "Active", false, []planner.Op{planner.OpNeq}},
		{"struct, equal", "Point", point{X: 1}, []planner.Op{planner.OpEq, planner.OpIn}},
		{"struct, different", "Point", point{X: 2}, []planner.Op{planner.OpNeq}},
		{"text and number", "Text", 3, []planner.Op{planner.OpNeq}},
		{"number and text", "Timeout", "3", []planner.Op{planner.OpNeq}},
		{"NaN field", "NaN", 1, []planner.Op{planner.OpNeq}},
		{"NaN value", "Timeout", math.NaN(), []planner.Op{planner.OpNeq}},
		{"nil value", "At", nil, []planner.Op{planner.OpNeq}},
		{"nil field", "Nothing", 1, []planner.Op{planner.OpNeq}},
	}
	ops := []planner.Op{
		planner.OpEq, planner.OpNeq, planner.OpGt, planner.OpGte,
		planner.OpLt, planner.OpLte, planner.OpIn, planner.OpBetween,
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, op := range ops {
				pred := planner.Predicate{
					Field: tc.field, Op: op, Value: tc.value,
					ValueEnd: tc.value, Values: []any{tc.value},
				}
				want := slices.Contains(tc.matches, op)
				if got := ev.Matches(entity, []planner.Predicate{pred}); got != want {
					t.Errorf("op %v = %v, want %v", op, got, want)
				}
			}
		})
	}

	between := []struct {
		name     string
		field    string
		from, to any
		want     bool
	}{
		{"inside", "At", before, after, true},
		{"below", "At", after, after.Add(time.Hour), false},
		{"above", "At", before.Add(-time.Hour), before, false},
		{"lower bound has no order", "At", "2026", after, false},
		{"upper bound has no order", "At", before, "2027", false},
		{"bool", "Active", false, true, false},
	}
	for _, tc := range between {
		t.Run("BETWEEN "+tc.name, func(t *testing.T) {
			pred := planner.Predicate{Field: tc.field, Op: planner.OpBetween, Value: tc.from, ValueEnd: tc.to}
			if got := ev.Matches(entity, []planner.Predicate{pred}); got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// TestMatchPredicateNonStructEntity verifies that passing a non-struct value
// to Matches returns false without panicking.
func TestMatchPredicateNonStructEntity(t *testing.T) {
	ev := newEvaluator(t) // built for testEntity struct
	pred := planner.Predicate{Field: "Name", Op: planner.OpEq, Value: "x"}

	// Pass a plain string (not a struct) as entity.
	got := ev.Matches("not-a-struct", []planner.Predicate{pred})
	if got {
		t.Error("expected Matches=false for non-struct entity")
	}
}
