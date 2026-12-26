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
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// timeRecord pairs an indexed time with an unindexed twin, so one query can be
// asked of the tagged field and of a plain full scan.
type timeRecord struct {
	ID    uint64     `json:"id"`
	Name  string     `json:"name"`
	Team  string     `json:"team" index:"true"`
	At    time.Time  `json:"at"`
	AtIx  time.Time  `json:"at_ix" index:"true"`
	PtrIx *time.Time `json:"ptr_ix,omitempty" index:"true"`
}

// EntityID implements Entity.
func (r *timeRecord) EntityID() uint64 { return r.ID }

// SetEntityID implements Entity.
func (r *timeRecord) SetEntityID(id uint64) { r.ID = id }

// timeRecordBase is the instant the record "base" holds.
var timeRecordBase = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// newTimeDAO returns a DAO holding five instants, in time order: early,
// before, base, frac and late, and a record "zero" with no time set. The JSON
// texts of the five sort in another order.
func newTimeDAO(t *testing.T) (GenericDAO[*timeRecord], *indexOnlyStore) {
	t.Helper()
	store := &indexOnlyStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	d, err := New(store, "timed", func() *timeRecord { return &timeRecord{} })
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	east, west := time.FixedZone("east", 9*3600), time.FixedZone("west", -9*3600)
	for _, r := range []struct {
		name, team string
		at         time.Time
	}{
		{"early", "red", timeRecordBase.Add(-time.Hour).In(east)},
		{"before", "blue", timeRecordBase.Add(-time.Nanosecond)},
		{"base", "red", timeRecordBase},
		{"frac", "blue", timeRecordBase.Add(500 * time.Millisecond)},
		{"late", "red", timeRecordBase.Add(time.Hour).In(west)},
	} {
		at := r.at
		if err := d.Save(context.Background(), &timeRecord{Name: r.name, Team: r.team, At: at, AtIx: at, PtrIx: &at}); err != nil {
			t.Fatalf("Save(%s): %v", r.name, err)
		}
	}
	if err := d.Save(context.Background(), &timeRecord{Name: "zero", Team: "red"}); err != nil {
		t.Fatalf("Save(zero): %v", err)
	}
	return d, store
}

// timeRecordNames returns the records' names, sorted.
func timeRecordNames(records []*timeRecord) []string {
	names := make([]string, len(records))
	for i, r := range records {
		names[i] = r.Name
	}
	slices.Sort(names)
	return names
}

// TestDAO_IndexedTimeAnswersAsFullScan proves every operator on an indexed
// time field selects what it selects on an unindexed one, across offsets and
// fractions of a second.
func TestDAO_IndexedTimeAnswersAsFullScan(t *testing.T) {
	d, _ := newTimeDAO(t)
	base := timeRecordBase
	other := base.In(time.FixedZone("other", -5*3600))
	for _, tc := range []struct {
		name string
		op   string
		args []any
		want []string
	}{
		{"equal", "= ?", []any{base}, []string{"base"}},
		{"equal at another offset", "= ?", []any{other}, []string{"base"}},
		{"not equal", "!= ?", []any{other}, []string{"before", "early", "frac", "late", "zero"}},
		{"in", "IN ?", []any{[]time.Time{other, base.Add(500 * time.Millisecond)}}, []string{"base", "frac"}},
		{"after", "> ?", []any{other}, []string{"frac", "late"}},
		{"from", ">= ?", []any{other}, []string{"base", "frac", "late"}},
		{"until", "< ?", []any{other}, []string{"before", "early", "zero"}},
		{"through", "<= ?", []any{other}, []string{"base", "before", "early", "zero"}},
		{"between", "BETWEEN ? AND ?", []any{base.Add(-time.Nanosecond), base.Add(time.Second).In(other.Location())}, []string{"base", "before", "frac"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, field := range []string{"At", "AtIx", "PtrIx"} {
				want := tc.want
				if field == "PtrIx" && tc.op != "!= ?" {
					// The pointer of "zero" is nil: it has no order.
					want = slices.DeleteFunc(slices.Clone(want), func(n string) bool { return n == "zero" })
				}
				got, err := d.Find(context.Background()).Where(field+" "+tc.op, tc.args...).Execute()
				if err != nil {
					t.Fatalf("%s: %v", field, err)
				}
				if names := timeRecordNames(got); !slices.Equal(names, want) {
					t.Errorf("%s = %v; want %v", field, names, want)
				}
			}
		})
	}
}

// TestDAO_IndexedTimeLeavesOtherIndexesInUse proves a time predicate beside an
// indexed one filters what the other index selects.
func TestDAO_IndexedTimeLeavesOtherIndexesInUse(t *testing.T) {
	d, store := newTimeDAO(t)
	store.sealed.Store(true)
	got, err := d.Find(context.Background()).Where("Team = ?", "red").Where("AtIx >= ?", timeRecordBase).Execute()
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if names := timeRecordNames(got); !slices.Equal(names, []string{"base", "late"}) {
		t.Errorf("got %v; want [base late]", names)
	}
}

// TestDAO_TimeIndexVerbsAnswerAsFullScan proves the verbs that name an index
// answer a time value by instant.
func TestDAO_TimeIndexVerbsAnswerAsFullScan(t *testing.T) {
	d, _ := newTimeDAO(t)
	ctx := context.Background()
	other := timeRecordBase.In(time.FixedZone("other", -5*3600))

	for _, field := range []string{"AtIx", "PtrIx"} {
		got, err := d.QueryByIndex(ctx, field, other)
		if err != nil {
			t.Fatalf("QueryByIndex(%s): %v", field, err)
		}
		if names := timeRecordNames(got); !slices.Equal(names, []string{"base"}) {
			t.Errorf("QueryByIndex(%s) = %v; want [base]", field, names)
		}
		n, err := d.CountByIndex(ctx, field, other)
		if err != nil || n != 1 {
			t.Errorf("CountByIndex(%s) = %d, %v; want 1", field, n, err)
		}
		page, err := d.PageByIndex(ctx, field, other, PageQuery{Page: 1, PageSize: 10})
		if err != nil {
			t.Fatalf("PageByIndex(%s): %v", field, err)
		}
		if names := timeRecordNames(page.Entities); page.Total != 1 || !slices.Equal(names, []string{"base"}) {
			t.Errorf("PageByIndex(%s) = %v of %d; want [base] of 1", field, names, page.Total)
		}
	}

	for _, tc := range []struct {
		name       string
		start, end any
		want       []string
	}{
		{"half open", other, timeRecordBase.Add(time.Hour), []string{"base", "frac"}},
		{"open end", other, nil, []string{"base", "frac", "late"}},
		{"open start", nil, other, []string{"before", "early", "zero"}},
		{"typed nil end", other, (*time.Time)(nil), []string{"base", "frac", "late"}},
		{"bound with no order", other, "2027", []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.ScanByIndex(ctx, "AtIx", tc.start, tc.end)
			if err != nil {
				t.Fatalf("ScanByIndex: %v", err)
			}
			if names := timeRecordNames(got); !slices.Equal(names, tc.want) {
				t.Errorf("got %v; want %v", names, tc.want)
			}
		})
	}
}

// TestDAO_TimeIndexVerbsKeepTheIndex proves the verbs that name an index still
// ask the store when the scan does not apply: for a value that is the stored
// text, and for a field with no index.
func TestDAO_TimeIndexVerbsKeepTheIndex(t *testing.T) {
	d, store := newTimeDAO(t)
	store.sealed.Store(true)
	ctx := context.Background()

	got, err := d.QueryByIndex(ctx, "AtIx", "2026-01-01T12:00:00Z")
	if err != nil {
		t.Fatalf("QueryByIndex(stored text): %v", err)
	}
	if names := timeRecordNames(got); !slices.Equal(names, []string{"base"}) {
		t.Errorf("QueryByIndex(stored text) = %v; want [base]", names)
	}
	if _, err := d.QueryByIndex(ctx, "At", timeRecordBase); err == nil || errors.Is(err, errFullScan) {
		t.Errorf("QueryByIndex on a field with no index = %v; want the store's refusal", err)
	}

	// A failed scan is an error, never an empty answer.
	if _, err := d.QueryByIndex(ctx, "AtIx", timeRecordBase); !errors.Is(err, errFullScan) {
		t.Errorf("QueryByIndex over a refused scan = %v; want errFullScan", err)
	}
	if _, err := d.ScanByIndex(ctx, "AtIx", timeRecordBase, nil); !errors.Is(err, errFullScan) {
		t.Errorf("ScanByIndex over a refused scan = %v; want errFullScan", err)
	}
}

// TestDAO_TimeIndexVerbsRefusedByStore proves a store with no indexes still
// refuses the verbs that name one, for a time value too.
func TestDAO_TimeIndexVerbsRefusedByStore(t *testing.T) {
	store := refusingIndexStore{kvstore.NewMemoryKVStore()}
	d, err := New(store, "timed", func() *timeRecord { return &timeRecord{} })
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := d.QueryByIndex(context.Background(), "AtIx", timeRecordBase); !errors.Is(err, kvstore.ErrIndexUnsupported) {
		t.Errorf("QueryByIndex = %v; want ErrIndexUnsupported", err)
	}
}

// TestDAO_TimeIndexVerbsSkipMalformedRecord proves a record that does not
// decode is left out, as a full scan leaves it out, and hides no other.
func TestDAO_TimeIndexVerbsSkipMalformedRecord(t *testing.T) {
	d, store := newTimeDAO(t)
	ctx := context.Background()
	key := d.(*genericDAO[*timeRecord]).prefixKey() + "malformed"
	if err := store.Put(ctx, key, []byte(`{"name":1,"at_ix":"2026-01-01T12:00:00Z"}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if n, err := d.CountByIndex(ctx, "AtIx", timeRecordBase); err != nil || n != 1 {
		t.Errorf("CountByIndex = %d, %v; want 1", n, err)
	}
}

// timeCompound declares compound indexes whose time member is first, second
// and last, and one with no time member.
type timeCompound struct {
	ID uint64    `json:"id"`
	A  string    `json:"a"`
	B  string    `json:"b"`
	T  time.Time `json:"t"`
}

// EntityID implements Entity.
func (r *timeCompound) EntityID() uint64 { return r.ID }

// SetEntityID implements Entity.
func (r *timeCompound) SetEntityID(id uint64) { r.ID = id }

// CompoundIndexes implements index.CompoundIndexRegisterer.
func (*timeCompound) CompoundIndexes() []index.CompoundIndexDef {
	return []index.CompoundIndexDef{
		{Fields: []string{"T", "A"}},
		{Fields: []string{"A", "T", "B"}},
		{Fields: []string{"A", "B", "T"}, Unique: true},
		{Fields: []string{"A", "B"}, Unique: true},
	}
}

// TestDAO_CompoundIndexWithTimeMember proves a query on the fields before a
// time member, with and without the time, selects the right records.
func TestDAO_CompoundIndexWithTimeMember(t *testing.T) {
	ctx := context.Background()
	d, err := New(kvstore.NewMemoryKVStore(), "tc", func() *timeCompound { return &timeCompound{} })
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i, r := range []timeCompound{
		{A: "a", B: "b", T: timeRecordBase},
		{A: "a", B: "c", T: timeRecordBase},
		{A: "b", B: "b", T: timeRecordBase.Add(time.Hour)},
	} {
		if err := d.Save(ctx, &r); err != nil {
			t.Fatalf("Save(%d): %v", i, err)
		}
	}
	other := timeRecordBase.In(time.FixedZone("other", -5*3600))
	for _, tc := range []struct {
		name  string
		query *QueryBuilder[*timeCompound]
	}{
		{"fields before the time", d.Find(ctx).Where("A = ?", "a").Where("B = ?", "b")},
		{"every field", d.Find(ctx).Where("A = ?", "a").Where("B = ?", "b").Where("T = ?", other)},
		{"range on the time", d.Find(ctx).Where("A = ?", "a").Where("B = ?", "b").Where("T >= ?", other)},
		{"time first", d.Find(ctx).Where("T = ?", other).Where("A = ?", "a").Where("B != ?", "c")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.query.Execute()
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(got) != 1 || got[0].A != "a" || got[0].B != "b" {
				t.Errorf("got %d records; want the one with A=a, B=b", len(got))
			}
		})
	}
}

// TestDAO_BuildCatalog_LeavesTimeFieldsOut proves no advertised index offers a
// time field, and that a compound index keeps the fields before one.
func TestDAO_BuildCatalog_LeavesTimeFieldsOut(t *testing.T) {
	d, err := New(newCompoundTestStore(), "tc", func() *timeCompound { return &timeCompound{} })
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	type advertised struct {
		fields []string
		unique bool
	}
	got := make(map[string]advertised)
	for _, idx := range d.(*genericDAO[*timeCompound]).buildCatalog().AvailableIndexes() {
		if len(idx.FieldTypes) != len(idx.FieldNames) {
			t.Errorf("%s: %d types for %d fields", idx.Name, len(idx.FieldTypes), len(idx.FieldNames))
		}
		got[idx.Name] = advertised{idx.FieldNames, idx.Unique}
	}
	want := map[string]advertised{
		// Only the whole of a unique index names one record.
		"tc.A_B_T": {[]string{"A", "B"}, false},
		"tc.A_B":   {[]string{"A", "B"}, true},
	}
	for name, w := range want {
		if g, ok := got[name]; !ok || g.unique != w.unique || !slices.Equal(g.fields, w.fields) {
			t.Errorf("%s = %+v; want %+v", name, g, w)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("index %s is advertised", name)
		}
	}
}
