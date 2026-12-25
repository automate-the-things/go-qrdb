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

package planner

import (
	"cmp"
	"math"
	"math/big"
	"reflect"
	"strings"
	"time"
)

// EntityEvaluator evaluates a set of predicates against entity values using
// pre-computed struct field indexes for efficient repeated access.
//
// EntityEvaluator is safe for concurrent read-only use after construction.
// It is not safe to call NewEntityEvaluator on the same entityType concurrently.
type EntityEvaluator struct {
	entityType reflect.Type
	fieldIdx   map[string]int // struct field name → field index within the struct
}

// NewEntityEvaluator builds an EntityEvaluator for the given struct type.
// entityType must be a reflect.Type whose Kind is reflect.Struct; a pointer
// to a struct is also accepted and unwrapped automatically.
//
// Returns FieldNotFoundError if entityType is not a struct or pointer-to-struct.
func NewEntityEvaluator(entityType reflect.Type) (*EntityEvaluator, error) {
	// Unwrap a single level of pointer.
	if entityType.Kind() == reflect.Pointer {
		entityType = entityType.Elem()
	}
	if entityType.Kind() != reflect.Struct {
		return nil, &FieldNotFoundError{
			Field:      "<type>",
			EntityType: entityType.String(),
		}
	}

	fieldIdx := make(map[string]int, entityType.NumField())
	for i := 0; i < entityType.NumField(); i++ {
		fieldIdx[entityType.Field(i).Name] = i
	}

	return &EntityEvaluator{
		entityType: entityType,
		fieldIdx:   fieldIdx,
	}, nil
}

// Matches returns true if entity satisfies all predicates (AND semantics).
// entity must be a struct or pointer-to-struct whose dynamic type matches
// the type used to construct EntityEvaluator. If any predicate's field is
// not present on the entity, that predicate evaluates to false.
func (e *EntityEvaluator) Matches(entity interface{}, predicates []Predicate) bool {
	if len(predicates) == 0 {
		return true
	}

	v := reflect.ValueOf(entity)
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return false
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return false
	}

	for _, pred := range predicates {
		if !e.matchPredicate(v, pred) {
			return false
		}
	}
	return true
}

// matchPredicate evaluates a single predicate against a struct value.
func (e *EntityEvaluator) matchPredicate(v reflect.Value, pred Predicate) bool {
	idx, ok := e.fieldIdx[pred.Field]
	if !ok {
		return false
	}

	fieldVal := v.Field(idx).Interface()

	switch pred.Op {
	case OpEq:
		return equalValues(fieldVal, pred.Value)

	case OpNeq:
		return !equalValues(fieldVal, pred.Value)

	case OpGt:
		c, ordered := compareValues(fieldVal, pred.Value)
		return ordered && c > 0

	case OpGte:
		c, ordered := compareValues(fieldVal, pred.Value)
		return ordered && c >= 0

	case OpLt:
		c, ordered := compareValues(fieldVal, pred.Value)
		return ordered && c < 0

	case OpLte:
		c, ordered := compareValues(fieldVal, pred.Value)
		return ordered && c <= 0

	case OpBetween:
		lo, loOrdered := compareValues(fieldVal, pred.Value)
		hi, hiOrdered := compareValues(fieldVal, pred.ValueEnd)
		return loOrdered && hiOrdered && lo >= 0 && hi <= 0

	case OpPrefix:
		s, ok1 := fieldVal.(string)
		prefix, ok2 := pred.Value.(string)
		if !ok1 || !ok2 {
			return false
		}
		return strings.HasPrefix(s, prefix)

	case OpIn:
		for _, candidate := range pred.Values {
			if equalValues(fieldVal, candidate) {
				return true
			}
		}
		return false
	}

	return false
}

// equalValues reports whether a and b are equal: numbers, strings and times by
// value, as compareValues compares them, and everything else by
// reflect.DeepEqual. NaN equals nothing.
func equalValues(a, b interface{}) bool {
	if c, ordered := compareValues(a, b); ordered {
		return c == 0
	}
	if _, _, numbers := compareNumbers(a, b); numbers {
		return false // NaN
	}
	return reflect.DeepEqual(a, b)
}

// compareValues compares two values that have an order and returns:
//
//	-1 if a < b
//	 0 if a == b
//	+1 if a > b
//
// Two strings compare as text, two numbers by value and two times by instant,
// whatever their defined types. ordered is false, and the comparison 0, for
// every other pair: a type with no order such as bool, two values of different
// kinds, and NaN.
func compareValues(a, b interface{}) (c int, ordered bool) {
	if at, ok := timeValue(a); ok {
		bt, ok := timeValue(b)
		if !ok {
			return 0, false
		}
		return at.Compare(bt), true
	}

	av, bv := reflect.ValueOf(a), reflect.ValueOf(b)
	if av.Kind() == reflect.String && bv.Kind() == reflect.String {
		return strings.Compare(av.String(), bv.String()), true
	}

	c, ordered, _ = compareNumbers(a, b)
	return c, ordered
}

// timeValue returns the time v holds, itself or through a non-nil pointer.
func timeValue(v interface{}) (time.Time, bool) {
	switch t := v.(type) {
	case time.Time:
		return t, true
	case *time.Time:
		if t != nil {
			return *t, true
		}
	}
	return time.Time{}, false
}

// compareNumbers compares a and b by value without rounding, so two integers
// above 2^53 that differ never compare as equal. ok is false when either is
// not an integer or floating-point number; ordered is false when either is
// NaN. The comparison is 0 in both cases.
func compareNumbers(a, b interface{}) (c int, ordered, ok bool) {
	av, bv := reflect.ValueOf(a), reflect.ValueOf(b)
	if !isNumber(av) || !isNumber(bv) {
		return 0, false, false
	}
	switch {
	case isNaN(av) || isNaN(bv):
		return 0, false, true
	case av.CanInt() && bv.CanInt():
		return cmp.Compare(av.Int(), bv.Int()), true, true
	case av.CanUint() && bv.CanUint():
		return cmp.Compare(av.Uint(), bv.Uint()), true, true
	case av.CanFloat() && bv.CanFloat():
		return cmp.Compare(av.Float(), bv.Float()), true, true
	default:
		return exactFloat(av).Cmp(exactFloat(bv)), true, true
	}
}

// isNumber reports whether v holds an integer or floating-point number.
func isNumber(v reflect.Value) bool {
	return v.CanInt() || v.CanUint() || v.CanFloat()
}

// isNaN reports whether v holds a floating-point NaN.
func isNaN(v reflect.Value) bool {
	return v.CanFloat() && math.IsNaN(v.Float())
}

// exactFloat returns the number v holds, which must not be NaN. The setters
// pick a precision that holds the whole operand: 64 bits for an integer and
// 53 for a float.
func exactFloat(v reflect.Value) *big.Float {
	switch {
	case v.CanInt():
		return new(big.Float).SetInt64(v.Int())
	case v.CanUint():
		return new(big.Float).SetUint64(v.Uint())
	default:
		return new(big.Float).SetFloat64(v.Float())
	}
}
