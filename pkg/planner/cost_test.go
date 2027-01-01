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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/planner"
)

// TestPlanEqWithUniqueIndex_CostOne verifies the full-scan cost via the Plan
// output for a unique index lookup. The cost model is validated indirectly
// through the public API since cost constants are unexported.
func TestCostUniqueIndexLookup(t *testing.T) {
	p := planner.New(planner.NewStaticCatalog([]planner.IndexInfo{
		{Name: "idx.Email", FieldName: "Email", Unique: true, FieldType: "string"},
	}))
	plan := p.Plan([]planner.Predicate{
		{Field: "Email", Op: planner.OpEq, Value: "x@example.com"},
	})
	if plan.EstimatedCost != 1 {
		t.Errorf("unique lookup cost: want 1, got %f", plan.EstimatedCost)
	}
}

func TestCostNonUniqueIndexLookup(t *testing.T) {
	p := planner.New(planner.NewStaticCatalog([]planner.IndexInfo{
		{Name: "idx.Email", FieldName: "Email", Unique: false, FieldType: "string"},
	}))
	plan := p.Plan([]planner.Predicate{
		{Field: "Email", Op: planner.OpEq, Value: "x@example.com"},
	})
	if plan.EstimatedCost != 10 {
		t.Errorf("non-unique lookup cost: want 10, got %f", plan.EstimatedCost)
	}
}

func TestCostIndexScan(t *testing.T) {
	p := planner.New(planner.NewStaticCatalog([]planner.IndexInfo{
		{Name: "idx.Age", FieldName: "Age", Unique: false, FieldType: "uint64"},
	}))
	plan := p.Plan([]planner.Predicate{
		{Field: "Age", Op: planner.OpGt, Value: uint64(18)},
	})
	if plan.EstimatedCost != 50 {
		t.Errorf("index scan cost: want 50, got %f", plan.EstimatedCost)
	}
}

func TestCostFullScan(t *testing.T) {
	p := planner.New(planner.NewStaticCatalog([]planner.IndexInfo{}))
	plan := p.Plan([]planner.Predicate{
		{Field: "Age", Op: planner.OpEq, Value: uint64(30)},
	})
	if plan.EstimatedCost != 1000 {
		t.Errorf("full scan cost: want 1000, got %f", plan.EstimatedCost)
	}
}

func TestCostUniqueIndexScanNotCheaperThanLookup(t *testing.T) {
	// A range scan on a unique index should use the scan cost (50), not the
	// unique lookup cost (1), because the range may span multiple values.
	p := planner.New(planner.NewStaticCatalog([]planner.IndexInfo{
		{Name: "idx.Email", FieldName: "Email", Unique: true, FieldType: "string"},
	}))
	plan := p.Plan([]planner.Predicate{
		{Field: "Email", Op: planner.OpPrefix, Value: "alice"},
	})
	if plan.EstimatedCost != 50 {
		t.Errorf("unique index scan cost: want 50, got %f", plan.EstimatedCost)
	}
}

func TestCostOpInUsesNonUniqueCost(t *testing.T) {
	// OpIn on a unique index still uses non-unique cost (10) because the set
	// may contain multiple values requiring multiple lookups.
	p := planner.New(planner.NewStaticCatalog([]planner.IndexInfo{
		{Name: "idx.Email", FieldName: "Email", Unique: true, FieldType: "string"},
	}))
	plan := p.Plan([]planner.Predicate{
		{
			Field:  "Email",
			Op:     planner.OpIn,
			Values: []interface{}{"a@x.com", "b@x.com"},
		},
	})
	if plan.EstimatedCost != 10 {
		t.Errorf("OpIn cost: want 10, got %f", plan.EstimatedCost)
	}
}
