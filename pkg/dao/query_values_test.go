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

package dao

import (
	"context"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// valueRecord pairs each kind of field with an indexed twin, so one query can
// be asked of the index and of the evaluator.
type valueRecord struct {
	ID      uint64    `json:"id"`
	Name    string    `json:"name"`
	Email   string    `json:"email"`
	EmailIx string    `json:"email_ix" index:"true"`
	Age     int64     `json:"age"`
	AgeIx   int64     `json:"age_ix" index:"true"`
	Count   uint64    `json:"count"`
	Score   float64   `json:"score"`
	Code    string    `json:"code"`
	At      time.Time `json:"at"`
	// Swapped's JSON name is the Go name of the field after it.
	Swapped string `json:"Target"`
	Target  string `json:"target"`
}

// EntityID implements Entity.
func (r *valueRecord) EntityID() uint64 { return r.ID }

// SetEntityID implements Entity.
func (r *valueRecord) SetEntityID(id uint64) { r.ID = id }

// newValueDAO returns a DAO over an indexOnlyStore seeded with records.
func newValueDAO(t *testing.T, records ...*valueRecord) (GenericDAO[*valueRecord], *indexOnlyStore) {
	t.Helper()
	store := &indexOnlyStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	d, err := New(store, "value", func() *valueRecord { return &valueRecord{} })
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for _, r := range records {
		if err := d.Save(context.Background(), r); err != nil {
			t.Fatalf("Save(%s): %v", r.Name, err)
		}
	}
	return d, store
}

// recordNames returns the records' names in result order.
func recordNames(records []*valueRecord) []string {
	names := make([]string, len(records))
	for i, r := range records {
		names[i] = r.Name
	}
	return names
}

// whereCase is one filter and the records it selects, in name order.
type whereCase struct {
	name string
	expr string
	arg  interface{}
	want []string
}

// runWhere checks each case's answer as a set.
func runWhere(t *testing.T, d GenericDAO[*valueRecord], cases []whereCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.Find(context.Background()).Where(tc.expr, tc.arg).Execute()
			if err != nil {
				t.Fatalf("%s %v: %v", tc.expr, tc.arg, err)
			}
			names := recordNames(got)
			slices.Sort(names)
			if !slices.Equal(names, tc.want) {
				t.Errorf("%s %v = %v; want %v", tc.expr, tc.arg, names, tc.want)
			}
		})
	}
}

// TestWhere_JSONFieldName proves a field's JSON name selects what its Go name
// does, evaluated in memory and answered by an index.
func TestWhere_JSONFieldName(t *testing.T) {
	d, store := newValueDAO(t,
		&valueRecord{Name: "alice", Email: "a@x", EmailIx: "a@x", Swapped: "one", Target: "two"},
		&valueRecord{Name: "bob", Email: "b@x", EmailIx: "b@x", Swapped: "two", Target: "one"},
	)
	runWhere(t, d, []whereCase{
		{"unindexed JSON name", "email = ?", "a@x", []string{"alice"}},
		{"unindexed Go name", "Email = ?", "a@x", []string{"alice"}},
		{"unindexed JSON name range", "email > ?", "a@x", []string{"bob"}},
		{"Go name wins over another field's JSON name", "Target = ?", "one", []string{"bob"}},
		{"JSON name of the shadowed field's twin", "target = ?", "one", []string{"bob"}},
	})

	// Sealed, the store refuses a full scan: only the index can answer.
	store.sealed.Store(true)
	runWhere(t, d, []whereCase{
		{"indexed JSON name", "email_ix = ?", "a@x", []string{"alice"}},
		{"indexed JSON name range", "email_ix > ?", "a@x", []string{"bob"}},
	})
}

// TestWhere_NumbersCompareByValue proves =, != and IN compare numbers of
// different Go types by value, exactly, with and without an index.
func TestWhere_NumbersCompareByValue(t *testing.T) {
	const big = int64(1) << 53
	d, store := newValueDAO(t,
		&valueRecord{Name: "neg", Age: -5, AgeIx: -5, Count: 1, Score: -5},
		&valueRecord{Name: "thirty", Age: 30, AgeIx: 30, Count: 30, Score: 30},
		&valueRecord{Name: "big", Age: big, AgeIx: big, Count: 1 << 53, Score: 1 << 53},
		&valueRecord{Name: "big1", Age: big + 1, AgeIx: big + 1, Count: math.MaxUint64, Score: 0.5},
	)

	both := func(field string) []whereCase {
		return []whereCase{
			{field + " = int", field + " = ?", 30, []string{"thirty"}},
			{field + " = uint8", field + " = ?", uint8(30), []string{"thirty"}},
			{field + " = float64", field + " = ?", 30.0, []string{"thirty"}},
			{field + " = fraction", field + " = ?", 30.5, []string{}},
			{field + " = negative", field + " = ?", -5, []string{"neg"}},
			{field + " = 2^53", field + " = ?", int(big), []string{"big"}},
			{field + " = 2^53+1", field + " = ?", uint64(big + 1), []string{"big1"}},
			{field + " = float 2^53", field + " = ?", float64(big), []string{"big"}},
			{field + " IN []int", field + " IN ?", []int{-5, 30, 30}, []string{"neg", "thirty"}},
			{field + " IN []uint64", field + " IN ?", []uint64{uint64(big + 1)}, []string{"big1"}},
			{field + " IN mixed", field + " IN ?", []interface{}{30, 30.0, "x"}, []string{"thirty"}},
			{field + " IN empty", field + " IN ?", []int{}, []string{}},
			{field + " IN scalar", field + " IN ?", 30, []string{"thirty"}},
		}
	}

	runWhere(t, d, both("Age"))
	runWhere(t, d, []whereCase{
		{"!= int", "Age != ?", 30, []string{"big", "big1", "neg"}},
		{"!= int indexed", "AgeIx != ?", 30, []string{"big", "big1", "neg"}},
		{"!= 2^53", "Age != ?", int(big), []string{"big1", "neg", "thirty"}},
		{"unsigned field, int", "Count = ?", 30, []string{"thirty"}},
		{"unsigned field, negative", "Count = ?", -1, []string{}},
		{"float field, int", "Score = ?", 30, []string{"thirty"}},
		{"float field, 2^53+1", "Score = ?", big + 1, []string{}},
		{"NaN equals nothing", "Score = ?", math.NaN(), []string{}},
		{"text is not a number", "Age = ?", "30", []string{}},
		{"<= 2^53", "Age <= ?", int(big), []string{"big", "neg", "thirty"}},
	})

	store.sealed.Store(true)
	runWhere(t, d, both("AgeIx"))
}

// TestWhere_INOnIndexedText proves every value of an IN list reaches the
// index, and that a record several values select is returned once.
func TestWhere_INOnIndexedText(t *testing.T) {
	d, store := newValueDAO(t,
		&valueRecord{Name: "alice", EmailIx: "a@x"},
		&valueRecord{Name: "bob", EmailIx: "b@x"},
		&valueRecord{Name: "carol", EmailIx: "c@x"},
	)
	store.sealed.Store(true)
	runWhere(t, d, []whereCase{
		{"two values", "EmailIx IN ?", []string{"a@x", "c@x"}, []string{"alice", "carol"}},
		{"repeated value", "EmailIx IN ?", []string{"b@x", "b@x"}, []string{"bob"}},
		{"no value stored", "EmailIx IN ?", []string{"z@x"}, []string{}},
	})
}

// TestOrderBy_ComparesByType proves OrderBy sorts numbers by value and times
// in time order, keeps text order for text, and is stable.
func TestOrderBy_ComparesByType(t *testing.T) {
	const big = int64(1) << 53
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	records := []*valueRecord{
		{Name: "a", Age: 10, Count: 10, Score: 10, Code: "10", At: base},
		{Name: "b", Age: big + 1, Count: math.MaxUint64, Score: 1e21, Code: "9", At: base.Add(-time.Hour).In(time.FixedZone("east", 9*3600))},
		{Name: "c", Age: -10, Count: 2, Score: -0.5, Code: "2", At: base.Add(time.Hour).In(time.FixedZone("west", -9*3600))},
		{Name: "d", Age: big, Count: math.MaxUint64 - 1, Score: 2.5, Code: "100", At: base.Add(time.Nanosecond)},
		{Name: "e", Age: 2, Count: 0, Score: -10, Code: "-1", At: base.Add(-time.Nanosecond)},
	}
	d, _ := newValueDAO(t, records...)

	for _, tc := range []struct {
		field string
		want  []string
	}{
		{"Age", []string{"c", "e", "a", "d", "b"}},
		{"Count", []string{"e", "c", "a", "d", "b"}},
		{"Score", []string{"e", "c", "d", "a", "b"}},
		{"Code", []string{"e", "a", "d", "c", "b"}}, // text order: "-1" "10" "100" "2" "9"
		{"At", []string{"b", "e", "a", "d", "c"}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			got, err := d.Find(context.Background()).OrderBy(tc.field).Execute()
			if err != nil {
				t.Fatalf("ascending: %v", err)
			}
			if names := recordNames(got); !slices.Equal(names, tc.want) {
				t.Errorf("ascending = %v; want %v", names, tc.want)
			}

			want := slices.Clone(tc.want)
			slices.Reverse(want)
			page, err := d.Find(context.Background()).OrderBy(tc.field, SortDescending).Page(1, 10).ExecutePage()
			if err != nil {
				t.Fatalf("descending: %v", err)
			}
			if names := recordNames(page.Entities); !slices.Equal(names, want) {
				t.Errorf("descending = %v; want %v", names, want)
			}
		})
	}
}

// TestSortEntitiesByField_Stable proves equal keys keep their order in both
// directions, and that NaN has one place in the order: before every number.
func TestSortEntitiesByField_Stable(t *testing.T) {
	entities := func() []*valueRecord {
		return []*valueRecord{
			{Name: "ten1", Score: 10}, {Name: "nan", Score: math.NaN()}, {Name: "two1", Score: 2},
			{Name: "ten2", Score: 10}, {Name: "two2", Score: 2},
		}
	}
	asc := entities()
	sortEntitiesByField(asc, "Score", SortAscending)
	if got, want := recordNames(asc), []string{"nan", "two1", "two2", "ten1", "ten2"}; !slices.Equal(got, want) {
		t.Errorf("ascending = %v; want %v", got, want)
	}
	desc := entities()
	sortEntitiesByField(desc, "Score", SortDescending)
	if got, want := recordNames(desc), []string{"ten1", "ten2", "two1", "two2", "nan"}; !slices.Equal(got, want) {
		t.Errorf("descending = %v; want %v", got, want)
	}
}
