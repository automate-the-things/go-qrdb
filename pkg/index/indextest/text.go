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

package indextest

import (
	"bytes"
	"sort"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// textValues holds text values whose raw bytes, followed by a ':' separator,
// do not sort in value order: "a" against values that extend it with a byte
// below ':' ("a/x", "a1") and with ':' itself ("a:b"), and a value holding a
// zero byte.
var textValues = []string{"a", "a1", "a/x", "a:b", "a\x00b", "b"}

// textConfig is the configuration of a text index at
// index.TextEncodingVersion.
func textConfig(unique bool) index.IndexConfig {
	cfg := index.IndexConfig{
		Name:          "t",
		Type:          index.IndexTypeNormal,
		ValueType:     index.IndexValueTypeString,
		CaseSensitive: true,
		TextEncoding:  index.TextEncodingVersion,
	}
	if unique {
		cfg.Type = index.IndexTypeUnique
		cfg.Unique = true
	}
	return cfg
}

// populateText stores each of textValues under the entity key "key:"+value.
func populateText(t *testing.T, idx index.Index) {
	t.Helper()
	for _, v := range textValues {
		if err := idx.Put([]byte("key:"+v), []byte(v)); err != nil {
			t.Fatalf("Put(%q): %v", v, err)
		}
	}
}

// TextKeyOrder runs the value-order contract of a text index at
// index.TextEncodingVersion against indexes built by newIndex: a value that
// contains ':' is a value like any other, entries sort by value, and a range
// honours an exclusive start and an inclusive end.
func TextKeyOrder(t *testing.T, newIndex Factory) {
	t.Helper()

	// An exact lookup returns only the records that hold the value.
	t.Run("LookupIsExact", func(t *testing.T) {
		idx := newIndex(t, textConfig(false))
		populateText(t, idx)
		for _, v := range textValues {
			got, err := idx.Get([]byte(v))
			if err != nil {
				t.Fatalf("Get(%q): %v", v, err)
			}
			if len(got) != 1 || string(got[0]) != "key:"+v {
				t.Errorf("Get(%q) = %q, want [%q]", v, got, "key:"+v)
			}
		}
	})

	// A unique index refuses only an equal value.
	t.Run("UniqueRefusesOnlyEqual", func(t *testing.T) {
		idx := newIndex(t, textConfig(true))
		if err := idx.Put([]byte("key:a:b"), []byte("a:b")); err != nil {
			t.Fatalf("Put(a:b): %v", err)
		}
		if err := idx.Put([]byte("key:a"), []byte("a")); err != nil {
			t.Fatalf("Put(a) beside a:b: %v, want nil", err)
		}
		if err := idx.Put([]byte("key:other"), []byte("a")); err == nil {
			t.Error("Put(a) under a second key: nil error, want a unique violation")
		}
		if err := idx.Put([]byte("key:other"), []byte("a:b")); err == nil {
			t.Error("Put(a:b) under a second key: nil error, want a unique violation")
		}
	})

	// Every value's exclusive upper bound returns exactly the values below
	// it, so a page by position is a page by value.
	t.Run("ValueOrder", func(t *testing.T) {
		idx := newIndex(t, textConfig(false))
		populateText(t, idx)
		sorted := append([]string(nil), textValues...)
		sort.Slice(sorted, func(i, j int) bool { return bytes.Compare([]byte(sorted[i]), []byte(sorted[j])) < 0 })
		for i, v := range sorted {
			result, err := idx.Scan(nil, []byte(v))
			if err != nil {
				t.Fatalf("Scan(nil, %q): %v", v, err)
			}
			assertValues(t, scanValues(t, result), append([]string{}, sorted[:i]...))
			result, err = idx.Scan([]byte(v), nil)
			if err != nil {
				t.Fatalf("Scan(%q, nil): %v", v, err)
			}
			assertValues(t, scanValues(t, result), append([]string{}, sorted[i:]...))
		}
	})

	// A range with an exclusive start and an inclusive end, each marked the
	// way pkg/sql/provider/range_translator.go marks it.
	t.Run("ExclusiveStartInclusiveEnd", func(t *testing.T) {
		idx := newIndex(t, textConfig(false))
		populateText(t, idx)
		for _, tc := range []struct {
			start, end string
			want       []string
		}{
			{"a", "a/x", []string{"a\x00b", "a/x"}},
			{"a/x", "a:b", []string{"a1", "a:b"}},
			{"a", "a", nil},
			{"a:b", "b", []string{"b"}},
		} {
			result, err := idx.Scan(AppendExclusiveSuffix([]byte(tc.start)), AppendExclusiveSuffix([]byte(tc.end)))
			if err != nil {
				t.Fatalf("Scan(> %q, <= %q): %v", tc.start, tc.end, err)
			}
			assertValues(t, scanValues(t, result), append([]string{}, tc.want...))
		}
	})
}


// TextEncodingRecorded checks that an index built by newIndex reports, through
// index.TextEncodingOf, the text encoding its definition records: version 0
// for a text index recorded before index.TextEncodingVersion, the new version
// for one recorded at it, and 0 for a numeric index, whose entries the text
// encoding never touches. An engine compares this value with the encoding a
// create asks for to decide whether the index is rebuilt.
func TextEncodingRecorded(t *testing.T, newIndex Factory) {
	t.Helper()

	legacy := textConfig(false)
	legacy.TextEncoding = 0
	numeric := index.IndexConfig{
		Name:            "n",
		Type:            index.IndexTypeNormal,
		ValueType:       index.IndexValueTypeNumeric,
		EncodingVersion: index.NumericEncodingVersion,
		TextEncoding:    index.TextEncodingVersion,
	}
	cases := []struct {
		name string
		cfg  index.IndexConfig
		want int
	}{
		{"Legacy", legacy, 0},
		{"Current", textConfig(false), index.TextEncodingVersion},
		{"Numeric", numeric, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := index.TextEncodingOf(newIndex(t, c.cfg)); got != c.want {
				t.Errorf("TextEncodingOf = %d, want %d", got, c.want)
			}
		})
	}
}
