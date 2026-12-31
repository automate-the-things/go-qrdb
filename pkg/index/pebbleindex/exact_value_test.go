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

package pebbleindex

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// valueEncodings are the ways an index stores its values, each with values
// whose raw bytes extend one another past a separator where the type has any.
var valueEncodings = []struct {
	name   string
	config index.IndexConfig
	values []string
}{
	{
		name:   "RawText",
		config: index.IndexConfig{Name: "v", CaseSensitive: true},
		values: []string{"", ":", "x", "x:", "x:a", "x:a:b", "y"},
	},
	{
		name:   "FoldedText",
		config: index.IndexConfig{Name: "v"},
		values: []string{"", ":", "x", "x:", "x:a", "x:a:b", "y"},
	},
	{
		name:   "KeyOrderText",
		config: index.IndexConfig{Name: "v", CaseSensitive: true, TextEncoding: index.TextEncodingVersion},
		values: []string{"", ":", "x", "x:", "x:a", "x:a:b", "y"},
	},
	{
		name:   "Numeric",
		config: index.IndexConfig{Name: "v", ValueType: index.IndexValueTypeNumeric, EncodingVersion: index.NumericEncodingVersion},
		values: []string{"-58", "0", "5", "58", "58.58", "5858"},
	},
}

// mustPut stores value under key.
func mustPut(t *testing.T, idx index.Index, key, value string) {
	t.Helper()
	if err := idx.Put([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Put(%q, %q): %v", key, value, err)
	}
}

// assertGet checks that value is held by exactly the keys want.
func assertGet(t *testing.T, idx index.Index, value string, want ...string) {
	t.Helper()
	keys, err := idx.Get([]byte(value))
	if err != nil {
		t.Fatalf("Get(%q): %v", value, err)
	}
	got := make([]string, 0, len(keys))
	for _, k := range keys {
		got = append(got, string(k))
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("Get(%q) = %q, want %q", value, got, want)
	}
}

// TestIndex_GetSkipsLongerValue: an entry of x:a is not an entry of x.
func TestIndex_GetSkipsLongerValue(t *testing.T) {
	idx, _ := newPebbleIdx(t, "v", false)
	mustPut(t, idx, "k1", "x:a")
	assertGet(t, idx, "x")
	assertGet(t, idx, "x:a", "k1")
}

// TestIndex_UniqueTakesPrefixOfHeldValue: a unique index that holds x:a takes
// x for another key, and still refuses a second holder of either value.
func TestIndex_UniqueTakesPrefixOfHeldValue(t *testing.T) {
	idx, _ := newPebbleIdx(t, "v", true)
	mustPut(t, idx, "k1", "x:a")
	mustPut(t, idx, "k2", "x")
	mustPut(t, idx, "k2", "x") // the holder may put its own value again

	for value, holder := range map[string]string{"x": "k2", "x:a": "k1"} {
		var violation *index.UniqueViolationError
		if err := idx.Put([]byte("k3"), []byte(value)); !errors.As(err, &violation) {
			t.Fatalf("Put(k3, %q) = %v, want *index.UniqueViolationError", value, err)
		}
		if string(violation.ExistingKey) != holder {
			t.Errorf("Put(k3, %q) names holder %q, want %q", value, violation.ExistingKey, holder)
		}
	}
}

// TestIndex_GetIsExact runs every value encoding over entity keys that hold
// the separator themselves, one of them 58 bytes long so that its length
// suffix ends in the separator's byte.
func TestIndex_GetIsExact(t *testing.T) {
	entityKeys := []string{"k", "a:k", ":", strings.Repeat(":", 58)}
	for _, enc := range valueEncodings {
		t.Run(enc.name, func(t *testing.T) {
			idx := newConfigured(t, enc.config)
			for _, v := range enc.values {
				for _, k := range entityKeys {
					mustPut(t, idx, k+v, v)
				}
			}
			for _, v := range enc.values {
				var want []string
				for _, k := range entityKeys {
					want = append(want, k+v)
				}
				assertGet(t, idx, v, want...)
			}

			// Removing one value's entries leaves every other value's.
			gone := enc.values[2]
			for _, k := range entityKeys {
				if err := idx.Delete([]byte(k+gone), []byte(gone)); err != nil {
					t.Fatalf("Delete(%q): %v", gone, err)
				}
			}
			for _, v := range enc.values {
				var want []string
				if v != gone {
					for _, k := range entityKeys {
						want = append(want, k+v)
					}
				}
				assertGet(t, idx, v, want...)
			}
		})
	}
}

// TestIndex_UniqueIsExact: under every value encoding a unique index takes
// each distinct value once and refuses it to a second key.
func TestIndex_UniqueIsExact(t *testing.T) {
	for _, enc := range valueEncodings {
		t.Run(enc.name, func(t *testing.T) {
			cfg := enc.config
			cfg.Unique = true
			idx := newConfigured(t, cfg)
			// Longest value first, so each shorter one meets its extensions.
			for _, v := range slices.Backward(enc.values) {
				mustPut(t, idx, "k"+v, v)
			}
			for _, v := range enc.values {
				var violation *index.UniqueViolationError
				if err := idx.Put([]byte("other"), []byte(v)); !errors.As(err, &violation) {
					t.Errorf("Put(other, %q) = %v, want *index.UniqueViolationError", v, err)
				}
				assertGet(t, idx, v, "k"+v)
			}
		})
	}
}

// TestIndex_EntryForm pins the stored form of a raw text entry.
func TestIndex_EntryForm(t *testing.T) {
	idx, db := newPebbleIdx(t, "v", false)
	mustPut(t, idx, "k1", "x:a")
	value, closer, err := db.Get([]byte("idx:v:x:a:k1\x00\x00\x00\x02"))
	if err != nil {
		t.Fatalf("read the entry of x:a under k1: %v", err)
	}
	if len(value) != 0 {
		t.Errorf("entry value = %q, want none", value)
	}
	if err := closer.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
