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

package planner

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// catalogWithCompound returns a catalog with both single-field and compound indexes.
func catalogWithCompound() IndexCatalog {
	return NewStaticCatalog([]IndexInfo{
		{Name: "messages.ConversationID", FieldName: "ConversationID", FieldType: "string"},
		{Name: "messages.Timestamp", FieldName: "Timestamp", FieldType: "int64"},
		{Name: "messages.IsRead", FieldName: "IsRead", FieldType: "bool"},
		{
			Name:       "messages.ConversationID_Timestamp",
			FieldNames: []string{"ConversationID", "Timestamp"},
			FieldTypes: []string{"string", "int64"},
		},
		{
			Name:       "messages.ConversationID_IsRead",
			FieldNames: []string{"ConversationID", "IsRead"},
			FieldTypes: []string{"string", "bool"},
		},
	})
}

func TestPlan_CompoundIndexSelected_TwoExactPredicates(t *testing.T) {
	p := New(catalogWithCompound())

	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "Timestamp", Op: OpEq, Value: int64(1000)},
	})

	require.NotNil(t, plan)
	assert.Equal(t, PlanCompoundIndexLookup, plan.Type)
	assert.Equal(t, "messages.ConversationID_Timestamp", plan.IndexName)
	assert.Len(t, plan.ExactValues, 2)
	assert.Empty(t, plan.PostFilters, "both predicates consumed by compound index")
}

// TestPlan_INValuesReachTheIndexLookup proves an IN predicate's set is on the
// plan, and that an empty set is not read as a lookup of one nil value.
func TestPlan_INValuesReachTheIndexLookup(t *testing.T) {
	p := New(catalogWithCompound())

	plan := p.Plan([]Predicate{{Field: "ConversationID", Op: OpIn, Values: []interface{}{"a", "b"}}})
	assert.Equal(t, PlanIndexLookup, plan.Type)
	assert.Equal(t, []interface{}{"a", "b"}, plan.ExactValues)

	plan = p.Plan([]Predicate{{Field: "ConversationID", Op: OpIn}})
	assert.Equal(t, PlanIndexLookup, plan.Type)
	assert.NotNil(t, plan.ExactValues)
	assert.Empty(t, plan.ExactValues)
}

// TestPlan_CompoundIndexNotUsedForIN proves a set never takes a place in a
// compound lookup, which holds one value per field.
func TestPlan_CompoundIndexNotUsedForIN(t *testing.T) {
	p := New(NewStaticCatalog([]IndexInfo{{
		Name:       "messages.A_B_C",
		FieldNames: []string{"A", "B", "C"},
		FieldTypes: []string{"string", "string", "string"},
	}}))
	in := Predicate{Field: "B", Op: OpIn, Values: []interface{}{"x", "y"}}

	plan := p.Plan([]Predicate{{Field: "A", Op: OpEq, Value: "a"}, in})
	assert.Equal(t, PlanFullScan, plan.Type)
	assert.Contains(t, plan.PostFilters, in)

	in.Field = "C"
	plan = p.Plan([]Predicate{{Field: "A", Op: OpEq, Value: "a"}, {Field: "B", Op: OpEq, Value: "b"}, in})
	assert.Equal(t, PlanCompoundIndexScan, plan.Type)
	assert.Equal(t, []interface{}{"a", "b"}, plan.ExactValues)
	assert.Equal(t, []Predicate{in}, plan.PostFilters)
}

// TestPlan_CompoundPartialEqualityScansThePrefix proves equality on fewer
// fields than the index has is a prefix scan without bounds, costed as a
// non-unique scan because a prefix may select many records of a unique index,
// and that equality on every field stays the exact lookup.
func TestPlan_CompoundPartialEqualityScansThePrefix(t *testing.T) {
	a := Predicate{Field: "A", Op: OpEq, Value: "a"}
	b := Predicate{Field: "B", Op: OpEq, Value: "b"}
	c := Predicate{Field: "C", Op: OpEq, Value: "c"}

	for _, tc := range []struct {
		name       string
		unique     bool
		predicates []Predicate
		wantType   PlanType
		wantValues []interface{}
		wantCost   float64
	}{
		{"2 of 3", false, []Predicate{a, b}, PlanCompoundIndexScan, []interface{}{"a", "b"}, costCompoundScan / 2},
		{"2 of 3 unique", true, []Predicate{a, b}, PlanCompoundIndexScan, []interface{}{"a", "b"}, costCompoundScan / 2},
		{"all 3", false, []Predicate{a, b, c}, PlanCompoundIndexLookup, []interface{}{"a", "b", "c"}, costCompoundLookup / 3},
		{"all 3 unique", true, []Predicate{a, b, c}, PlanCompoundIndexLookup, []interface{}{"a", "b", "c"}, costUniqueLookup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := New(NewStaticCatalog([]IndexInfo{{
				Name:       "messages.A_B_C",
				FieldNames: []string{"A", "B", "C"},
				FieldTypes: []string{"string", "string", "string"},
				Unique:     tc.unique,
			}}))

			plan := p.Plan(tc.predicates)
			require.NotNil(t, plan)
			assert.Equal(t, tc.wantType, plan.Type)
			assert.Equal(t, "messages.A_B_C", plan.IndexName)
			assert.Equal(t, tc.wantValues, plan.ExactValues)
			assert.Nil(t, plan.RangeStart)
			assert.Nil(t, plan.RangeEnd)
			assert.Empty(t, plan.PostFilters)
			assert.InDelta(t, tc.wantCost, plan.EstimatedCost, 1e-9)
		})
	}
}

// TestPlan_CompoundTimeMemberIsNotConsumed proves a condition on the time
// member of a compound index stays a post-filter, and that a value for every
// field before that member is a scan of the prefix, never an exact lookup.
func TestPlan_CompoundTimeMemberIsNotConsumed(t *testing.T) {
	a := Predicate{Field: "A", Op: OpEq, Value: "a"}
	b := Predicate{Field: "B", Op: OpEq, Value: "b"}
	p := New(NewStaticCatalog([]IndexInfo{{
		Name:       "messages.A_B_T",
		FieldNames: []string{"A", "B", "T"},
		FieldTypes: []string{"string", "string", "time.Time"},
		Unique:     true,
	}}))

	for _, tc := range []struct {
		name string
		time []Predicate
	}{
		{"no time", nil},
		{"equal time", []Predicate{{Field: "T", Op: OpEq, Value: "t"}}},
		{"range on the time", []Predicate{{Field: "T", Op: OpGte, Value: "t"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := p.Plan(append([]Predicate{a, b}, tc.time...))
			require.NotNil(t, plan)
			assert.Equal(t, PlanCompoundIndexScan, plan.Type)
			assert.Equal(t, []interface{}{"a", "b"}, plan.ExactValues)
			assert.Nil(t, plan.RangeStart)
			assert.Nil(t, plan.RangeEnd)
			assert.ElementsMatch(t, tc.time, plan.PostFilters)
			assert.InDelta(t, costCompoundScan/2, plan.EstimatedCost, 1e-9)
		})
	}
}

func TestPlan_CompoundIndexScan_PrefixPlusRange(t *testing.T) {
	p := New(catalogWithCompound())

	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "Timestamp", Op: OpGt, Value: int64(1000)},
	})

	require.NotNil(t, plan)
	assert.Equal(t, PlanCompoundIndexScan, plan.Type)
	assert.Equal(t, "messages.ConversationID_Timestamp", plan.IndexName)
	assert.Len(t, plan.ExactValues, 1)
	assert.Equal(t, "conv-1", plan.ExactValues[0])
	assert.Equal(t, int64(1000), plan.RangeStart)
	assert.Empty(t, plan.PostFilters)
}

func TestPlan_CompoundIndexScan_ExclusiveRangeStart(t *testing.T) {
	p := New(catalogWithCompound())

	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "Timestamp", Op: OpGt, Value: int64(1000)},
	})

	require.NotNil(t, plan)
	require.Equal(t, PlanCompoundIndexScan, plan.Type)
	assert.True(t, plan.RangeStartExclusive, "OpGt must exclude its bound")
	assert.False(t, plan.RangeEndExclusive)
}

// TestPlan_CompoundNumericPrefixIsNotConsumed proves a text prefix over a
// numeric compound member is not answered from the index: the member's terms
// are numbers, which hold no text prefix. The predicate stays a post-filter
// and the compound index is not chosen on one matched field.
func TestPlan_CompoundNumericPrefixIsNotConsumed(t *testing.T) {
	p := New(catalogWithCompound())

	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "Timestamp", Op: OpPrefix, Value: "10"},
	})

	require.NotNil(t, plan)
	assert.NotEqual(t, PlanCompoundIndexScan, plan.Type)
	require.Len(t, plan.PostFilters, 1)
	assert.Equal(t, "Timestamp", plan.PostFilters[0].Field)
	assert.Equal(t, OpPrefix, plan.PostFilters[0].Op)
}

func TestPlan_CompoundPreferredOverSingleField(t *testing.T) {
	p := New(catalogWithCompound())

	// Both ConversationID and IsRead have single-field indexes, but the
	// compound index (ConversationID, IsRead) should be preferred because
	// it covers both predicates.
	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "IsRead", Op: OpEq, Value: false},
	})

	require.NotNil(t, plan)
	assert.Equal(t, PlanCompoundIndexLookup, plan.Type)
	assert.Equal(t, "messages.ConversationID_IsRead", plan.IndexName)
	assert.Empty(t, plan.PostFilters)
}

func TestPlan_CompoundNotUsable_NoLeadingPrefix(t *testing.T) {
	p := New(catalogWithCompound())

	// Only Timestamp predicate -- compound index (ConversationID, Timestamp)
	// requires ConversationID as leading field.
	plan := p.Plan([]Predicate{
		{Field: "Timestamp", Op: OpEq, Value: int64(1000)},
	})

	require.NotNil(t, plan)
	// Should fall back to single-field index on Timestamp.
	assert.Equal(t, PlanIndexLookup, plan.Type)
	assert.Equal(t, "messages.Timestamp", plan.IndexName)
}

func TestPlan_CompoundWithPostFilter(t *testing.T) {
	p := New(catalogWithCompound())

	// Three predicates: compound covers ConversationID+Timestamp,
	// IsRead becomes a post-filter.
	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "Timestamp", Op: OpGt, Value: int64(1000)},
		{Field: "IsRead", Op: OpEq, Value: false},
	})

	require.NotNil(t, plan)
	// The planner should pick either compound index. ConversationID_Timestamp
	// covers ConversationID+Timestamp; ConversationID_IsRead covers
	// ConversationID+IsRead. Both cover 2 predicates. The plan should have
	// exactly 1 post-filter.
	assert.Len(t, plan.PostFilters, 1)
}

func TestPlan_IntersectionFallback(t *testing.T) {
	// Catalog with only single-field indexes (no compound).
	catalog := NewStaticCatalog([]IndexInfo{
		{Name: "messages.ConversationID", FieldName: "ConversationID", FieldType: "string"},
		{Name: "messages.IsRead", FieldName: "IsRead", FieldType: "bool"},
	})
	p := New(catalog)

	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "IsRead", Op: OpEq, Value: false},
	})

	require.NotNil(t, plan)
	// Intersection should be used since both predicates have indexes
	// and no compound index covers them.
	assert.Equal(t, PlanIndexIntersection, plan.Type)
	assert.Len(t, plan.SubPlans, 2)
	assert.Empty(t, plan.PostFilters)
}

func TestPlan_CompoundBeatsIntersection(t *testing.T) {
	p := New(catalogWithCompound())

	plan := p.Plan([]Predicate{
		{Field: "ConversationID", Op: OpEq, Value: "conv-1"},
		{Field: "IsRead", Op: OpEq, Value: false},
	})

	require.NotNil(t, plan)
	// Compound index should beat intersection because compound cost (3/2=1.5)
	// is less than intersection cost (10+15=25).
	assert.Equal(t, PlanCompoundIndexLookup, plan.Type)
}

func TestEstimateCompoundCost_Discount(t *testing.T) {
	// 2 fields matched: cost = 3/2 = 1.5
	cost := estimateCompoundCost(PlanCompoundIndexLookup, false, 2)
	assert.Equal(t, 1.5, cost)

	// 3 fields matched: cost = 3/3 = 1.0
	cost = estimateCompoundCost(PlanCompoundIndexLookup, false, 3)
	assert.Equal(t, 1.0, cost)

	// Unique: cost = 1 regardless of fields
	cost = estimateCompoundCost(PlanCompoundIndexLookup, true, 2)
	assert.Equal(t, costUniqueLookup, cost)

	// Scan with 2 fields: cost = 20/2 = 10
	cost = estimateCompoundCost(PlanCompoundIndexScan, false, 2)
	assert.Equal(t, 10.0, cost)
}

func TestPlanType_String_Compound(t *testing.T) {
	assert.Equal(t, "CompoundIndexLookup", PlanCompoundIndexLookup.String())
	assert.Equal(t, "CompoundIndexScan", PlanCompoundIndexScan.String())
	assert.Equal(t, "IndexIntersection", PlanIndexIntersection.String())
}

func TestIndexInfo_IsCompound(t *testing.T) {
	single := IndexInfo{FieldName: "Email"}
	assert.False(t, single.IsCompound())

	compound := IndexInfo{FieldNames: []string{"A", "B"}}
	assert.True(t, compound.IsCompound())

	oneField := IndexInfo{FieldNames: []string{"A"}}
	assert.False(t, oneField.IsCompound())
}
