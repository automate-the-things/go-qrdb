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

// TestOpString verifies every defined Op constant returns the correct
// string representation and that an undefined Op returns "unknown".
func TestOpString(t *testing.T) {
	tests := []struct {
		op   planner.Op
		want string
	}{
		{planner.OpEq, "="},
		{planner.OpNeq, "!="},
		{planner.OpGt, ">"},
		{planner.OpGte, ">="},
		{planner.OpLt, "<"},
		{planner.OpLte, "<="},
		{planner.OpBetween, "BETWEEN"},
		{planner.OpPrefix, "PREFIX"},
		{planner.OpIn, "IN"},
		{planner.Op(0), "unknown"},
		{planner.Op(255), "unknown"},
	}

	for _, tc := range tests {
		t.Run(tc.want, func(t *testing.T) {
			got := tc.op.String()
			if got != tc.want {
				t.Errorf("Op(%d).String() = %q, want %q", tc.op, got, tc.want)
			}
		})
	}
}

// TestPlanTypeString verifies every defined PlanType returns the correct
// string representation and that an undefined PlanType returns "unknown".
func TestPlanTypeString(t *testing.T) {
	tests := []struct {
		pt   planner.PlanType
		want string
	}{
		{planner.PlanFullScan, "FullScan"},
		{planner.PlanIndexLookup, "IndexLookup"},
		{planner.PlanIndexScan, "IndexScan"},
		{planner.PlanType(255), "unknown"},
	}

	for _, tc := range tests {
		t.Run(tc.want, func(t *testing.T) {
			got := tc.pt.String()
			if got != tc.want {
				t.Errorf("PlanType(%d).String() = %q, want %q", tc.pt, got, tc.want)
			}
		})
	}
}
