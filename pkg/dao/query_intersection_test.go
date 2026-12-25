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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// address is the target of a nested pointer, which %v prints as an address.
type address struct {
	Street string `json:"street"`
}

// pointerRecord has two indexed fields, each with an unindexed twin, and a
// nested pointer.
type pointerRecord struct {
	ID     uint64   `json:"id"`
	Name   string   `json:"name"`
	City   string   `json:"city"`
	CityIx string   `json:"city_ix" index:"true"`
	Age    int      `json:"age"`
	AgeIx  int      `json:"age_ix" index:"true"`
	Home   *address `json:"home"`
}

// EntityID implements Entity.
func (r *pointerRecord) EntityID() uint64 { return r.ID }

// SetEntityID implements Entity.
func (r *pointerRecord) SetEntityID(id uint64) { r.ID = id }

// stringerRecord is a pointerRecord whose every value has the same text.
type stringerRecord pointerRecord

// EntityID implements Entity.
func (r *stringerRecord) EntityID() uint64 { return r.ID }

// SetEntityID implements Entity.
func (r *stringerRecord) SetEntityID(id uint64) { r.ID = id }

// String implements fmt.Stringer.
func (r *stringerRecord) String() string { return "record" }

// oneIndexFailsStore refuses a query of one index with err.
type oneIndexFailsStore struct {
	*indexOnlyStore
	index string
	err   error
}

func (s *oneIndexFailsStore) QueryIndex(ctx context.Context, name string, value []byte) ([][]byte, error) {
	if name == s.index {
		return nil, s.err
	}
	return s.indexOnlyStore.QueryIndex(ctx, name, value)
}

// intersectionSeed holds one record for each way two predicates, City =
// "Oslo" and Age = 30, can match: both (twice), either one, and neither.
func intersectionSeed() []pointerRecord {
	mk := func(id uint64, name, city string, age int) pointerRecord {
		return pointerRecord{ID: id, Name: name, City: city, CityIx: city, Age: age, AgeIx: age, Home: &address{Street: name}}
	}
	return []pointerRecord{
		mk(1, "both1", "Oslo", 30),
		mk(2, "both2", "Oslo", 30),
		mk(3, "city", "Oslo", 40),
		mk(4, "age", "Rome", 30),
		mk(5, "neither", "Rome", 40),
	}
}

// checkIntersection asks the indexed fields what a full scan answers of their
// unindexed twins, and requires the same records. The store is sealed for the
// indexed query, so only the indexes can answer it.
func checkIntersection[E Entity](t *testing.T, newEntity func() E, wrap func(pointerRecord) E, name func(E) string) {
	t.Helper()
	ctx := context.Background()
	store := &indexOnlyStore{MemoryKVStore: kvstore.NewMemoryKVStore()}
	d, err := New(store, "record", newEntity)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for _, r := range intersectionSeed() {
		if err := d.Save(ctx, wrap(r)); err != nil {
			t.Fatalf("Save(%s): %v", r.Name, err)
		}
	}

	for _, tc := range []struct {
		name, city, age string
		want            []string
	}{
		{"two equalities", " = ?", " = ?", []string{"both1", "both2"}},
		{"two ranges", " < ?", " >= ?", []string{}},
		{"two inclusive ranges", " <= ?", " <= ?", []string{"both1", "both2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := func(suffix string) []string {
				got, err := d.Find(ctx).
					Where("City"+suffix+tc.city, "Oslo").
					Where("Age"+suffix+tc.age, 30).
					Execute()
				if err != nil {
					t.Fatalf("query of City%s and Age%s: %v", suffix, suffix, err)
				}
				names := make([]string, len(got))
				for i, e := range got {
					names[i] = name(e)
				}
				slices.Sort(names)
				return names
			}

			scanned := query("")
			store.sealed.Store(true)
			defer store.sealed.Store(false)
			indexed := query("Ix")

			if !slices.Equal(scanned, tc.want) {
				t.Errorf("full scan = %v; want %v", scanned, tc.want)
			}
			if !slices.Equal(indexed, tc.want) {
				t.Errorf("index intersection = %v; want %v", indexed, tc.want)
			}
		})
	}
}

// TestIndexIntersection_NestedPointer proves a matching record that holds a
// pointer is not dropped.
func TestIndexIntersection_NestedPointer(t *testing.T) {
	checkIntersection(t,
		func() *pointerRecord { return &pointerRecord{} },
		func(r pointerRecord) *pointerRecord { return &r },
		func(r *pointerRecord) string { return r.Name },
	)
}

// TestIndexIntersection_StringMethod proves records with the same text are
// not taken for one another.
func TestIndexIntersection_StringMethod(t *testing.T) {
	checkIntersection(t,
		func() *stringerRecord { return &stringerRecord{} },
		func(r pointerRecord) *stringerRecord { s := stringerRecord(r); return &s },
		func(r *stringerRecord) string { return r.Name },
	)
}

// TestIndexIntersection_IndexError proves an error from either index fails
// the query instead of widening its answer, and that an unsupported index
// falls back to a full scan with every predicate applied.
func TestIndexIntersection_IndexError(t *testing.T) {
	ctx := context.Background()
	errIndex := errors.New("index unavailable")

	for _, index := range []string{"record.CityIx", "record.AgeIx"} {
		t.Run(index, func(t *testing.T) {
			store := &oneIndexFailsStore{
				indexOnlyStore: &indexOnlyStore{MemoryKVStore: kvstore.NewMemoryKVStore()},
				index:          index,
				err:            errIndex,
			}
			d, err := New(store, "record", func() *pointerRecord { return &pointerRecord{} })
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for _, r := range intersectionSeed() {
				if err := d.Save(ctx, &r); err != nil {
					t.Fatalf("Save(%s): %v", r.Name, err)
				}
			}
			find := func() ([]*pointerRecord, error) {
				return d.Find(ctx).Where("CityIx = ?", "Oslo").Where("AgeIx = ?", 30).Execute()
			}

			if got, err := find(); !errors.Is(err, errIndex) || got != nil {
				t.Errorf("Execute = %v, %v; want nil, %v", got, err, errIndex)
			}

			store.err = kvstore.ErrIndexUnsupported
			got, err := find()
			if err != nil {
				t.Fatalf("Execute over an unsupported index: %v", err)
			}
			if len(got) != 2 {
				t.Errorf("Execute over an unsupported index returned %d records; want 2", len(got))
			}
		})
	}
}
