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

package index

import (
	"errors"
	"testing"
)

// pagedTextConfig is a text index in the order-preserving encoding.
func pagedTextConfig(name string) IndexConfig {
	c := normalConfig(name)
	c.TextEncoding = TextEncodingVersion
	return c
}

// TestPage_RefusesLegacyTextEncoding: a text index in encoding 0 stores
// "a0:" before "a:", so it is refused rather than paged out of value order
// (#2629).
func TestPage_RefusesLegacyTextEncoding(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, normalConfig("legacy"))
	for _, k := range []string{"k1", "k2"} {
		v := "a"
		if k == "k2" {
			v = "a0"
		}
		if err := idx.Put([]byte(k), []byte(v)); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	_, err := idx.Page(nil, []byte("a0"), nil, 10, nil)
	var ue *PageUnsupportedError
	if !errors.As(err, &ue) {
		t.Fatalf("err = %v, want *PageUnsupportedError", err)
	}

	paged := newTestStoragePebbleIndex(t, pagedTextConfig("paged"))
	if err := paged.Put([]byte("k1"), []byte("a")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := paged.Put([]byte("k2"), []byte("a0")); err != nil {
		t.Fatalf("put: %v", err)
	}
	page, err := paged.Page(nil, []byte("a0"), nil, 10, nil)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 1 || page.Entries[0].Value != "a" {
		t.Fatalf("page below a0 = %+v, want the one entry a", page.Entries)
	}
}
