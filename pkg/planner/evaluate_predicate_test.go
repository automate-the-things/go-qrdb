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

package planner_test

import (
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/planner"
)

// predicateEntity has one string field and two numeric fields to match predicates against.
type predicateEntity struct {
	Name  string
	Score float64
	Count uint64
}

// TestMatchPredicate_UnknownOp verifies that matchPredicate returns false for
// an unrecognised Op value. This exercises the default case at the end of the
// switch statement.
func TestMatchPredicate_UnknownOp(t *testing.T) {
	ev, err := planner.NewEntityEvaluator(reflect.TypeOf(predicateEntity{}))
	if err != nil {
		t.Fatalf("NewEntityEvaluator: %v", err)
	}
	entity := predicateEntity{Name: "Alice", Score: 9.5, Count: 3}

	// Use an Op value that is not defined in the planner package (255).
	unknownOp := planner.Op(255)
	pred := planner.Predicate{Field: "Name", Op: unknownOp, Value: "Alice"}

	matched := ev.Matches(entity, []planner.Predicate{pred})
	if matched {
		t.Error("expected Matches to return false for unknown Op")
	}
}

// TestMatchPredicate_OpPrefix_NonStringField verifies that OpPrefix returns
// false when the field value is not a string.
func TestMatchPredicate_OpPrefix_NonStringField(t *testing.T) {
	ev, err := planner.NewEntityEvaluator(reflect.TypeOf(predicateEntity{}))
	if err != nil {
		t.Fatalf("NewEntityEvaluator: %v", err)
	}
	entity := predicateEntity{Name: "Alice", Score: 9.5, Count: 42}

	// Count is uint64, not a string — OpPrefix should return false.
	pred := planner.Predicate{Field: "Count", Op: planner.OpPrefix, Value: "4"}
	matched := ev.Matches(entity, []planner.Predicate{pred})
	if matched {
		t.Error("expected OpPrefix to return false for non-string field")
	}
}
