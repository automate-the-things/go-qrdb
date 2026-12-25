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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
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

// putAll puts every (key, value) pair into idx.
func putAll(t *testing.T, idx *StoragePebbleIndex, pairs ...string) {
	t.Helper()
	for i := 0; i+1 < len(pairs); i += 2 {
		if err := idx.Put([]byte(pairs[i]), []byte(pairs[i+1])); err != nil {
			t.Fatalf("put %s: %v", pairs[i], err)
		}
	}
}

// TestPage_PositionBoundToIndex: a position names its index and encoding,
// so one taken from another index with the same encoding, in the same
// storage, is refused with *InvalidPagePositionError; a position still
// continues after its own entry is deleted (#2629).
func TestPage_PositionBoundToIndex(t *testing.T) {
	stg, err := pebbleStorage.New(pebbleStorage.TestConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("pebbleStorage.New: %v", err)
	}
	t.Cleanup(func() { _ = stg.Close() })
	a, err := NewStoragePebbleIndex(stg, pagedTextConfig("a"), testLogger(t))
	if err != nil {
		t.Fatalf("index a: %v", err)
	}
	b, err := NewStoragePebbleIndex(stg, pagedTextConfig("b"), testLogger(t))
	if err != nil {
		t.Fatalf("index b: %v", err)
	}
	putAll(t, a, "k1", "v", "k2", "v", "k3", "v")
	putAll(t, b, "k1", "v", "k2", "v", "k3", "v")

	first, err := a.Page(nil, nil, nil, 1, nil)
	if err != nil {
		t.Fatalf("page a: %v", err)
	}
	if _, err := b.Page(nil, nil, first.Position, 1, nil); !errors.As(err, new(*InvalidPagePositionError)) {
		t.Fatalf("a's position on b: err = %v, want *InvalidPagePositionError", err)
	}
	numeric := normalConfig("a")
	numeric.ValueType = IndexValueTypeNumeric
	numeric.EncodingVersion = NumericEncodingVersion
	n, err := NewStoragePebbleIndex(stg, numeric, testLogger(t))
	if err != nil {
		t.Fatalf("numeric index: %v", err)
	}
	if _, err := n.Page(nil, nil, first.Position, 1, nil); !errors.As(err, new(*InvalidPagePositionError)) {
		t.Fatalf("a text position on a numeric index of the same name: err = %v, want *InvalidPagePositionError", err)
	}

	if err := a.Delete([]byte("k1"), []byte("v")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	next, err := a.Page(nil, nil, first.Position, 1, nil)
	if err != nil {
		t.Fatalf("continue after a deleted entry: %v", err)
	}
	if len(next.Entries) != 1 || string(next.Entries[0].Key) != "k2" {
		t.Fatalf("continue after a deleted entry = %+v, want k2", next.Entries)
	}
}

// TestPage_PositionNeverNamesHiddenEntry: an entry skip hides is never the
// page's position, even as the last entry read; a page of only hidden
// entries with more to read fails closed (#2629).
func TestPage_PositionNeverNamesHiddenEntry(t *testing.T) {
	hide := func(key []byte) bool { return len(key) > 0 && key[0] == 's' }
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("hidden"))
	putAll(t, idx, "k1", "v", "s1", "v")

	page, err := idx.Page(nil, nil, nil, 2, hide)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "k1" || page.More {
		t.Fatalf("page = %+v more=%v, want k1 alone and no more", page.Entries, page.More)
	}
	if _, key, ok := idx.decodePosition(page.Position); !ok || string(key) != "k1" {
		t.Fatalf("position names %q (ok=%v), want k1", key, ok)
	}

	// Only a hidden entry: an empty page with no position.
	only := newTestStoragePebbleIndex(t, pagedTextConfig("only"))
	putAll(t, only, "s1", "v")
	page, err = only.Page(nil, nil, nil, 5, hide)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 0 || page.Position != nil || page.More {
		t.Fatalf("page = %+v position=%q more=%v, want empty, no position, no more", page.Entries, page.Position, page.More)
	}

	// A hidden entry fills the limit and more follow: an empty page whose
	// position lies past s1 without naming it, and the next page returns t1.
	putAll(t, only, "t1", "v")
	page, err = only.Page(nil, nil, nil, 1, hide)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page.Entries) != 0 || !page.More || page.Position == nil {
		t.Fatalf("page = %+v position=%q more=%v, want empty, a position and more", page.Entries, page.Position, page.More)
	}
	// The position is a seek position of the index -- its header in the
	// clear, the rest sealed -- naming no entry in the clear, and it opens,
	// authenticated, to t1's entry, the first the page did not read, never
	// to s1. A sealed byte changed, it no longer opens.
	layout, _, ok := only.positionBody(page.Position)
	if !ok || layout != pageSeekPositionVersion || !bytes.HasPrefix(page.Position, only.appendPositionHeader(nil, pageSeekPositionVersion)) {
		t.Fatalf("position %q is not a seek position of the index", page.Position)
	}
	if _, _, ok := only.decodePosition(page.Position); ok {
		t.Fatalf("position %q names an entry in the clear", page.Position)
	}
	next, ok := only.decodeSeekPosition(page.Position)
	if !ok {
		t.Fatalf("seek position %q does not open", page.Position)
	}
	if _, key, err := only.parseKey(next); err != nil || string(key) != "t1" {
		t.Fatalf("seek position opens to the entry of %q (err %v), want t1's", key, err)
	}
	tampered := bytes.Clone(page.Position)
	tampered[len(tampered)-1] ^= 0x01
	if _, ok := only.decodeSeekPosition(tampered); ok {
		t.Fatal("a seek position with a sealed byte changed still opens")
	}
	page, err = only.Page(nil, nil, page.Position, 1, hide)
	if err != nil {
		t.Fatalf("next page: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "t1" || page.More {
		t.Fatalf("next page = %+v more=%v, want t1 alone and no more", page.Entries, page.More)
	}
}

// sharesRun reports whether pos holds any run of n consecutive bytes of
// secret.
func sharesRun(pos, secret []byte, n int) bool {
	for i := 0; i+n <= len(secret); i++ {
		if bytes.Contains(pos, secret[i:i+n]) {
			return true
		}
	}
	return false
}

// TestPage_SeekPositionHoldsNoHiddenBytes walks an index whose hidden
// entries share their value and a long record-key prefix (#2625 F5): each
// empty page's position holds no run of six bytes of any hidden entry's
// value, stored term or record key, and the walk still reaches the visible
// entry past them.
func TestPage_SeekPositionHoldsNoHiddenBytes(t *testing.T) {
	hide := func(key []byte) bool { return bytes.HasPrefix(key, []byte("sys/")) }
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("leak"))
	var secrets [][]byte
	for i, value := range []string{"SECRETVALUEPREFIX-0001", "SECRETVALUEPREFIX-0001", "SECRETVALUEPREFIX-0001", "SECRETVALUEPREFIX-0001", "SECRETVALUEPREFIX-0002"} {
		key := fmt.Sprintf("sys/HIDDENRECORDKEY-%02d", i)
		putAll(t, idx, key, value)
		term, err := idx.resolveScanBound([]byte(value), "test")
		if err != nil {
			t.Fatalf("term of %s: %v", value, err)
		}
		secrets = append(secrets, []byte(key), []byte(value), term)
	}
	putAll(t, idx, "visible", "zzz")

	var got []string
	var after []byte
	empty := 0
	for pages := 0; ; pages++ {
		if pages > 10 {
			t.Fatalf("walk did not end; read %q", got)
		}
		page, err := idx.Page(nil, nil, after, 2, hide)
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		for _, e := range page.Entries {
			got = append(got, string(e.Key))
		}
		if len(page.Entries) == 0 && page.Position != nil {
			empty++
			for _, secret := range secrets {
				if sharesRun(page.Position, secret, 6) {
					t.Fatalf("page %d: position %q holds bytes of hidden %q", pages, page.Position, secret)
				}
			}
		}
		if !page.More {
			break
		}
		after = page.Position
	}
	if empty < 2 {
		t.Fatalf("%d empty pages with a position, want at least 2: the walk did not cross the hidden run", empty)
	}
	if !slices.Equal(got, []string{"visible"}) {
		t.Fatalf("walk = %q, want [visible]", got)
	}
}

// TestPage_RefusesMalformedSeekPosition refuses every seek position whose
// body is not one this index seals (#2625 F3): bytes that are not sealed, a
// sealed body cut short or altered, a body sealed for another index, and
// sealed bodies that are not canonical. Each is refused with
// *InvalidPagePositionError, and the position the index seals for k2
// continues at k2.
func TestPage_RefusesMalformedSeekPosition(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("seek"))
	other := newTestStoragePebbleIndex(t, pagedTextConfig("seek2"))
	putAll(t, idx, "k1", "v", "k2", "v")
	termV, err := idx.resolveScanBound([]byte("v"), "test")
	if err != nil {
		t.Fatalf("term of v: %v", err)
	}
	header := idx.appendPositionHeader(nil, pageSeekPositionVersion)
	seal := func(plain []byte) []byte {
		key, err := pageSeekKey()
		if err != nil {
			t.Fatalf("seek key: %v", err)
		}
		sealed, err := aesgcm.EncryptWithAAD(key, plain, header)
		if err != nil {
			t.Fatalf("seal: %v", err)
		}
		return append(slices.Clone(header), sealed...)
	}
	padded := func(body []byte) []byte {
		if r := len(body) % seekPointPad; r != 0 {
			body = append(body, make([]byte, seekPointPad-r)...)
		}
		return body
	}
	point := func(term []byte, key string) []byte {
		p := idx.buildKey(term, []byte(key))[len(idx.buildIndexPrefix()):]
		return append(binary.AppendUvarint(nil, uint64(len(p))), p...)
	}

	good, err := idx.encodeSeekPosition(idx.buildKey(termV, []byte("k2")))
	if err != nil {
		t.Fatalf("seal k2: %v", err)
	}
	altered := slices.Clone(good)
	altered[len(altered)-1] ^= 0x01
	otherSealed, err := other.encodeSeekPosition(other.buildKey(termV, []byte("k2")))
	if err != nil {
		t.Fatalf("seal for seek2: %v", err)
	}
	otherHeader := other.appendPositionHeader(nil, pageSeekPositionVersion)
	nonZeroPad := padded(point(termV, "k2"))
	nonZeroPad[len(nonZeroPad)-1] = 0x01

	for name, pos := range map[string][]byte{
		"not sealed":               append(slices.Clone(header), bytes.Repeat([]byte{'A'}, 2*seekPointPad)...),
		"cut short":                good[:len(good)-1],
		"altered":                  altered,
		"sealed for another index": append(slices.Clone(header), otherSealed[len(otherHeader):]...),
		"not padded":               seal(point(termV, "k2")),
		"no key":                   seal(padded([]byte{0})),
		"key length past the body": seal(padded(binary.AppendUvarint(nil, 2*seekPointPad))),
		"padding not zero":         seal(nonZeroPad),
		"padding a whole block":    seal(append(padded(point(termV, "k2")), make([]byte, seekPointPad)...)),
		"not an entry key":         seal(padded(append(binary.AppendUvarint(nil, 1), 'x'))),
		"non-canonical term":       seal(padded(point([]byte("v"), "k2"))),
	} {
		if _, err := idx.Page(nil, nil, pos, 1, nil); !errors.As(err, new(*InvalidPagePositionError)) {
			t.Errorf("%s: err = %v, want *InvalidPagePositionError", name, err)
		}
	}

	for name, pos := range map[string][]byte{"sealed by the index": good, "sealed here by hand": seal(padded(point(termV, "k2")))} {
		page, err := idx.Page(nil, nil, pos, 1, nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(page.Entries) != 1 || string(page.Entries[0].Key) != "k2" {
			t.Fatalf("%s: page = %+v, want k2", name, page.Entries)
		}
	}
}

// TestPage_WalksPastHiddenRuns: a run of hidden entries longer than the limit,
// at the start, between and after visible entries, never stops a walk: every
// page progresses, the walk returns each visible entry once, and no position
// names a hidden entry.
func TestPage_WalksPastHiddenRuns(t *testing.T) {
	hide := func(key []byte) bool { return len(key) > 0 && key[0] == 's' }
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("runs"))
	for i := 0; i < 7; i++ {
		putAll(t, idx, fmt.Sprintf("s%02d", i), "a", fmt.Sprintf("s%02d", i), "c", fmt.Sprintf("s%02d", i), "e")
	}
	putAll(t, idx, "k1", "b", "k2", "d")

	for limit := 1; limit <= 4; limit++ {
		var got []string
		var after []byte
		for pages := 0; ; pages++ {
			if pages > 30 {
				t.Fatalf("limit %d: walk did not end", limit)
			}
			page, err := idx.Page(nil, nil, after, limit, hide)
			if err != nil {
				t.Fatalf("limit %d: page: %v", limit, err)
			}
			if len(page.Entries) > limit {
				t.Fatalf("limit %d: page holds %d entries", limit, len(page.Entries))
			}
			for _, e := range page.Entries {
				got = append(got, e.Value+"/"+string(e.Key))
			}
			if _, key, ok := idx.decodePosition(page.Position); ok && hide(key) {
				t.Fatalf("limit %d: position names hidden entry %q", limit, key)
			}
			if !page.More {
				break
			}
			if page.Position == nil || bytes.Equal(page.Position, after) {
				t.Fatalf("limit %d: page with more did not progress (position %q)", limit, page.Position)
			}
			after = page.Position
		}
		if want := []string{"b/k1", "d/k2"}; fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("limit %d: walk = %v, want %v", limit, got, want)
		}
	}
}

// walkKeys walks idx with pages of limit and returns the record keys in the
// order the pages return them, or the first error.
func walkKeys(t *testing.T, idx *StoragePebbleIndex, limit int) ([]string, error) {
	t.Helper()
	var keys []string
	var after []byte
	for pages := 0; pages < 100; pages++ {
		page, err := idx.Page(nil, nil, after, limit, nil)
		if err != nil {
			return keys, err
		}
		for _, e := range page.Entries {
			keys = append(keys, string(e.Key))
		}
		if !page.More {
			return keys, nil
		}
		after = page.Position
	}
	t.Fatal("walk did not end")
	return nil, nil
}

// TestPage_ZeroByteKeysKeyOrderOrRefused: entries with one value are stored
// by record key and its length, which puts "a\x00" before "a". A walk returns
// entries of one value in record-key order, bytewise, each at most once: where
// the stored order is key order it runs to completion at every limit, and where
// it is not -- a key that extends another with a zero byte -- the page that
// reads the inversion, past its limit or from a position, is refused with
// *PageUnsupportedError rather than returned out of key order (Codex P1
// page.go:448).
func TestPage_ZeroByteKeysKeyOrderOrRefused(t *testing.T) {
	for _, limit := range []int{1, 2, 10} {
		for _, set := range [][]string{
			{"a", "a\x00"},
			{"a", "a\x00\x00\x00\x00", "a\x00\x00\x00\x00\x01", "\x00", "b\x00c", "b"},
			{"b", "a\x01", "a", "\x01\x02", "\x01"},
			{"\x00a", "\x00b", "c\x00d", "c\x01"},
		} {
			idx := newTestStoragePebbleIndex(t, pagedTextConfig("zero"))
			for _, k := range set {
				putAll(t, idx, k, "v")
			}
			sorted := slices.Sorted(slices.Values(set))
			stored := storedKeyOrder(t, idx, "v", set)
			inverted := !slices.Equal(stored, sorted)
			if inverted && !slices.ContainsFunc(set, func(k string) bool { return strings.IndexByte(k, 0) >= 0 }) {
				t.Fatalf("keys %q: stored order %q, want key order %q", set, stored, sorted)
			}
			keys, err := walkKeys(t, idx, limit)
			if !slices.IsSorted(keys) || len(slices.Compact(slices.Clone(keys))) != len(keys) {
				t.Fatalf("limit %d, keys %q: walked %q, want key order, each at most once", limit, set, keys)
			}
			var ue *PageUnsupportedError
			switch {
			case inverted && !errors.As(err, &ue):
				t.Fatalf("limit %d, keys %q stored as %q: walked %q, err = %v, want *PageUnsupportedError", limit, set, stored, keys, err)
			case !inverted && (err != nil || !slices.Equal(keys, sorted)):
				t.Fatalf("limit %d, keys %q: walked %q, err = %v, want %q", limit, set, keys, err, sorted)
			}
		}
	}

	// A key written mid-walk that the stored order puts before a key it
	// extends: the walk returns what it read before in key order, then the
	// page that reads the inversion is refused.
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("live"))
	putAll(t, idx, "a", "v", "b", "v")
	page, err := idx.Page(nil, nil, nil, 1, nil)
	if err != nil || len(page.Entries) != 1 || string(page.Entries[0].Key) != "a" || !page.More {
		t.Fatalf("first page = %+v, err = %v, want a and more", page, err)
	}
	putAll(t, idx, "b\x00", "v")
	var ue *PageUnsupportedError
	if page, err = idx.Page(nil, nil, page.Position, 1, nil); !errors.As(err, &ue) {
		t.Fatalf("mid-walk page = %+v, err = %v, want *PageUnsupportedError", page, err)
	}

	// A position naming a key the stored order puts before a smaller key of
	// its value is refused, never resumed out of key order.
	idx = newTestStoragePebbleIndex(t, pagedTextConfig("resume"))
	putAll(t, idx, "a", "v", "a\x00", "v")
	termV, _ := idx.resolveScanBound([]byte("v"), "test")
	if page, err = idx.Page(nil, nil, idx.encodePosition(termV, []byte("a\x00\x00")), 1, nil); !errors.As(err, &ue) {
		t.Fatalf("resume after a\\x00\\x00 = %+v, err = %v, want *PageUnsupportedError", page, err)
	}
	// Past a key of one value the next value starts afresh.
	putAll(t, idx, "\x00", "w")
	if page, err = idx.Page(nil, nil, idx.encodePosition(termV, []byte("a")), 1, nil); err != nil || len(page.Entries) != 1 || string(page.Entries[0].Key) != "\x00" {
		t.Fatalf("resume after v/a = %+v, err = %v, want w/\\x00", page, err)
	}
}

// storedKeyOrder returns keys in the order idx stores their entries with
// value.
func storedKeyOrder(t *testing.T, idx *StoragePebbleIndex, value string, keys []string) []string {
	t.Helper()
	term, err := idx.resolveScanBound([]byte(value), "test")
	if err != nil {
		t.Fatalf("term of %q: %v", value, err)
	}
	out := slices.Clone(keys)
	slices.SortFunc(out, func(a, b string) int {
		return bytes.Compare(idx.buildKey(term, []byte(a)), idx.buildKey(term, []byte(b)))
	})
	return out
}

// TestPage_ErrorMessages: each page refusal names its index and says why.
func TestPage_ErrorMessages(t *testing.T) {
	for _, c := range []struct {
		err  error
		want []string
	}{
		{&PageLimitError{Limit: 0, Max: MaxPageLimit}, []string{"limit 0", "outside 1.."}},
		{&InvalidPagePositionError{IndexName: "ix"}, []string{`"ix"`, "not a position of this index"}},
		{&PageUnsupportedError{IndexName: "ix"}, []string{`"ix"`, "one page at a time"}},
		{&PageUnsupportedError{IndexName: "ix", Reason: "why"}, []string{`"ix"`, "one page at a time: why"}},
	} {
		msg := c.err.Error()
		for _, w := range c.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q, want it to contain %q", c.err, msg, w)
			}
		}
	}
	if (&PageUnsupportedError{IndexName: "ix"}).Error() == (&PageUnsupportedError{IndexName: "ix", Reason: "why"}).Error() {
		t.Error("a reason does not change the message")
	}
}

// TestPage_RefusesLimitOutOfRange: a limit outside 1..MaxPageLimit is
// refused with *PageLimitError before any read.
func TestPage_RefusesLimitOutOfRange(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("limit"))
	putAll(t, idx, "k1", "v")
	for _, limit := range []int{0, -1, MaxPageLimit + 1} {
		_, err := idx.Page(nil, nil, nil, limit, nil)
		var le *PageLimitError
		if !errors.As(err, &le) || le.Limit != limit || le.Max != MaxPageLimit {
			t.Fatalf("limit %d: err = %v, want *PageLimitError{%d, %d}", limit, err, limit, MaxPageLimit)
		}
	}
	if _, err := idx.Page(nil, nil, nil, MaxPageLimit, nil); err != nil {
		t.Fatalf("limit MaxPageLimit: %v", err)
	}
}

// TestPage_RefusesMalformedPosition: a position that is empty, of another
// layout version, truncated or of another encoding version is refused with
// *InvalidPagePositionError.
func TestPage_RefusesMalformedPosition(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("pos"))
	putAll(t, idx, "k1", "v", "k2", "v")
	termV, err := idx.resolveScanBound([]byte("v"), "test")
	if err != nil {
		t.Fatalf("term of v: %v", err)
	}
	good := idx.encodePosition(termV, []byte("k1"))

	otherVersion := append([]byte(nil), good...)
	otherVersion[0] = pageSeekPositionVersion + 1
	emptySeek := idx.appendPositionHeader(nil, pageSeekPositionVersion)

	head := []byte{pagePositionVersion}
	head = binary.AppendUvarint(head, uint64(len("pos")))
	head = append(head, "pos"...)
	kind, version := idx.positionEncoding()
	head = append(head, kind)
	wrongEncoding := binary.AppendUvarint(append([]byte(nil), head...), version+1)
	wrongEncoding = binary.AppendUvarint(wrongEncoding, 1)
	wrongEncoding = append(wrongEncoding, 'v')
	withVersion := binary.AppendUvarint(append([]byte(nil), head...), version)
	termTooLong := binary.AppendUvarint(append([]byte(nil), withVersion...), 99)
	noTermLength := append([]byte(nil), withVersion...)

	for name, pos := range map[string][]byte{
		"empty":                {},
		"other layout version": otherVersion,
		"name length too long": binary.AppendUvarint([]byte{pagePositionVersion}, 99),
		"no name length":       {pagePositionVersion},
		"no kind":              append(binary.AppendUvarint([]byte{pagePositionVersion}, 3), "pos"...),
		"other encoding":       wrongEncoding,
		"term length too long": termTooLong,
		"no term length":       noTermLength,
		"no encoding version":  append([]byte(nil), head...),
		"seek with no point":   emptySeek,
	} {
		if _, err := idx.Page(nil, nil, pos, 1, nil); !errors.As(err, new(*InvalidPagePositionError)) {
			t.Errorf("%s: err = %v, want *InvalidPagePositionError", name, err)
		}
	}
	page, err := idx.Page(nil, nil, good, 1, nil)
	if err != nil {
		t.Fatalf("good position: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "k2" {
		t.Fatalf("after k1 = %+v, want k2", page.Entries)
	}
	// A seek position naming k2 continues at k2.
	seek, err := idx.encodeSeekPosition(idx.buildKey(termV, []byte("k2")))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	page, err = idx.Page(nil, nil, seek, 1, nil)
	if err != nil {
		t.Fatalf("seek position: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "k2" {
		t.Fatalf("from the seek before k2 = %+v, want k2", page.Entries)
	}
}

// TestPage_RefusesNonCanonicalTerm: a position whose term is not one the
// index writes -- an unencoded or unterminated text term, trailing bytes, a
// case the index folds, a numeric term that does not decode -- is refused
// with *InvalidPagePositionError, never read as a seek key. A canonical term
// whose entries are all gone still continues the walk (#2629).
func TestPage_RefusesNonCanonicalTerm(t *testing.T) {
	folded := pagedTextConfig("fold")
	folded.CaseSensitive = false
	text := newTestStoragePebbleIndex(t, folded)
	putAll(t, text, "k1", "v", "k2", "w")
	termV, err := text.resolveScanBound([]byte("v"), "test")
	if err != nil {
		t.Fatalf("term of v: %v", err)
	}

	num := numericPageIndex(t, "numpos")
	putAll(t, num, "k3", "3", "k10", "10")
	term3, err := num.resolveScanBound([]byte("3"), "test")
	if err != nil {
		t.Fatalf("term of 3: %v", err)
	}

	for name, c := range map[string]struct {
		idx  *StoragePebbleIndex
		term []byte
	}{
		"text unencoded":      {text, []byte("v")},
		"text unterminated":   {text, termV[:len(termV)-1]},
		"text trailing bytes": {text, append(append([]byte(nil), termV...), 'x')},
		"text empty":          {text, []byte{}},
		"text case folded":    {text, EncodeTextValue([]byte("V"))},
		"numeric as text":     {num, []byte("3")},
		"numeric truncated":   {num, term3[:len(term3)-1]},
		"numeric trailing":    {num, append(append([]byte(nil), term3...), 0x01)},
		"numeric unknown tag": {num, []byte{0x09}},
		"numeric empty":       {num, []byte{}},
	} {
		pos := c.idx.encodePosition(c.term, []byte("k1"))
		if _, err := c.idx.Page(nil, nil, pos, 1, nil); !errors.As(err, new(*InvalidPagePositionError)) {
			t.Errorf("%s: err = %v, want *InvalidPagePositionError", name, err)
		}
	}

	page, err := num.Page(nil, nil, num.encodePosition(term3, []byte("k3")), 1, nil)
	if err != nil {
		t.Fatalf("numeric position: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "k10" {
		t.Fatalf("after 3 = %+v, want k10", page.Entries)
	}

	// The position's term has no entries any more: the walk goes on.
	if err := text.Delete([]byte("k1"), []byte("v")); err != nil {
		t.Fatalf("delete: %v", err)
	}
	page, err = text.Page(nil, nil, text.encodePosition(termV, []byte("k1")), 1, nil)
	if err != nil {
		t.Fatalf("position of a deleted value: %v", err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "k2" {
		t.Fatalf("after deleted v = %+v, want k2", page.Entries)
	}
}

// numericPageIndex is a numeric index in the current encoding.
func numericPageIndex(t *testing.T, name string) *StoragePebbleIndex {
	t.Helper()
	c := normalConfig(name)
	c.ValueType = IndexValueTypeNumeric
	c.EncodingVersion = NumericEncodingVersion
	return newTestStoragePebbleIndex(t, c)
}

// TestPage_NumericBounds: a numeric page reads the values in [start, end)
// in numeric order; a start or end that is not a number is refused.
func TestPage_NumericBounds(t *testing.T) {
	idx := numericPageIndex(t, "num")
	putAll(t, idx, "k10", "10", "k2", "2", "k3", "3", "k30", "30")

	page, err := idx.Page([]byte("3"), []byte("30"), nil, 10, nil)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	var keys []string
	for _, e := range page.Entries {
		keys = append(keys, string(e.Key))
	}
	if strings.Join(keys, ",") != "k3,k10" || page.More {
		t.Fatalf("[3, 30) = %q more=%v, want k3,k10 and no more", keys, page.More)
	}

	for name, bounds := range map[string][2][]byte{
		"start": {[]byte("three"), nil},
		"end":   {nil, []byte("thirty")},
	} {
		_, err := idx.Page(bounds[0], bounds[1], nil, 10, nil)
		var be *InvalidNumericBoundError
		if !errors.As(err, &be) {
			t.Errorf("non-numeric %s: err = %v, want *InvalidNumericBoundError", name, err)
		}
	}
}

// TestPage_EmptyRange: a start at or after the end, or a position at or
// past the end, reads nothing and returns an empty last page.
func TestPage_EmptyRange(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("empty"))
	putAll(t, idx, "k1", "a", "k2", "b", "k3", "c")
	termB, err := idx.resolveScanBound([]byte("b"), "test")
	if err != nil {
		t.Fatalf("term of b: %v", err)
	}
	for name, c := range map[string]struct{ start, end, after []byte }{
		"start after end":   {start: []byte("c"), end: []byte("a")},
		"start equals end":  {start: []byte("b"), end: []byte("b")},
		"position past end": {end: []byte("b"), after: idx.encodePosition(termB, []byte("k2"))},
	} {
		page, err := idx.Page(c.start, c.end, c.after, 5, nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(page.Entries) != 0 || page.More || page.Position != nil {
			t.Fatalf("%s: page = %+v more=%v position=%q, want empty", name, page.Entries, page.More, page.Position)
		}
	}
	// The last page of a walk: its entries, no more.
	page, err := idx.Page([]byte("b"), nil, nil, 5, nil)
	if err != nil {
		t.Fatalf("last page: %v", err)
	}
	if len(page.Entries) != 2 || page.More {
		t.Fatalf("last page = %+v more=%v, want b and c, no more", page.Entries, page.More)
	}
}

// TestPage_UnreadableEntry: an entry under the index prefix that is not an
// index key, or whose term the index never writes, fails the page with a
// storage error naming the index, never a page that drops it or returns a
// position the next page refuses.
func TestPage_UnreadableEntry(t *testing.T) {
	for name, tail := range map[string][]byte{
		"too short":                 []byte("x"),
		"key longer than the entry": append([]byte("xxxxx"), 0, 0, 0, 99),
		"no separator":              append([]byte("abk"), 0, 0, 0, 1),
	} {
		idx := newTestStoragePebbleIndex(t, pagedTextConfig("bad"))
		if err := idx.storage.Set(append(idx.buildIndexPrefix(), tail...), nil); err != nil {
			t.Fatalf("%s: set: %v", name, err)
		}
		_, err := idx.Page(nil, nil, nil, 5, nil)
		if err == nil || !strings.Contains(err.Error(), "unreadable entry") {
			t.Errorf("%s: err = %v, want an unreadable-entry error", name, err)
		}
	}

	// Structurally valid keys whose term this index never writes: the page
	// fails before it returns a position its own decoder refuses.
	text := pagedTextConfig("badterm")
	text.CaseSensitive = false
	termV, err := newTestStoragePebbleIndex(t, text).resolveScanBound([]byte("v"), "test")
	if err != nil {
		t.Fatalf("term of v: %v", err)
	}
	term3, err := numericPageIndex(t, "badnum").resolveScanBound([]byte("3"), "test")
	if err != nil {
		t.Fatalf("term of 3: %v", err)
	}
	for name, c := range map[string]struct {
		numeric bool
		term    []byte
	}{
		"text unencoded":      {false, []byte("v")},
		"text unterminated":   {false, termV[:len(termV)-1]},
		"text trailing bytes": {false, append(append([]byte(nil), termV...), 'x')},
		"text empty":          {false, []byte{}},
		"text case folded":    {false, EncodeTextValue([]byte("V"))},
		"numeric as text":     {true, []byte("3")},
		"numeric truncated":   {true, term3[:len(term3)-1]},
		"numeric trailing":    {true, append(append([]byte(nil), term3...), 0x01)},
		"numeric unknown tag": {true, []byte{0x09}},
		"numeric empty":       {true, []byte{}},
	} {
		idx := newTestStoragePebbleIndex(t, text)
		if c.numeric {
			idx = numericPageIndex(t, "badnum")
		}
		if err := idx.storage.Set(idx.buildKey(c.term, []byte("k1")), nil); err != nil {
			t.Fatalf("%s: set: %v", name, err)
		}
		if _, _, err := idx.parseKey(idx.buildKey(c.term, []byte("k1"))); err != nil {
			t.Fatalf("%s: key is not structurally valid: %v", name, err)
		}
		for _, limit := range []int{1, 5} {
			page, err := idx.Page(nil, nil, nil, limit, nil)
			if err == nil || !strings.Contains(err.Error(), "unreadable entry") {
				t.Errorf("%s, limit %d: page = %+v, err = %v, want an unreadable-entry error", name, limit, page, err)
			}
		}
	}
}

// unboundedReader hides the bounded capability of the reader it wraps.
type unboundedReader struct{ storage.Reader }

// failingReader is a bounded reader whose iterators report an error once
// they end.
type failingReader struct{ storage.Reader }

func (failingReader) IteratesBounded() bool { return true }

func (r failingReader) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return failingIterator{r.Reader.NewIterator(opts)}
}

type failingIterator struct{ storage.Iterator }

func (failingIterator) Error() error { return errors.New("disk read failed") }

// TestPageFrom_ReaderRefusals: a reader without the bounded capability is
// refused before it is read; an iterator error fails the page.
func TestPageFrom_ReaderRefusals(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("reader"))
	putAll(t, idx, "k1", "v")

	_, err := idx.PageFrom(unboundedReader{idx.storage}, nil, nil, nil, 5, nil)
	var ue *PageUnsupportedError
	if !errors.As(err, &ue) || !strings.Contains(ue.Reason, "bounded") {
		t.Fatalf("unbounded reader: err = %v, want *PageUnsupportedError naming the bounded range", err)
	}

	_, err = idx.PageFrom(failingReader{idx.storage}, nil, nil, nil, 5, nil)
	if err == nil || !strings.Contains(err.Error(), "disk read failed") || !strings.Contains(err.Error(), `"reader"`) {
		t.Fatalf("iterator error: err = %v, want it wrapped with the index name", err)
	}
}

// TestPageFrom_BufferedBatchRefused: a page read through a buffered batch,
// which sorts every pending write in its range before the first step, is
// refused naming the index and the bounded range, also when the batch holds
// staged entries of the index (SPEC row index-paging, #2749).
func TestPageFrom_BufferedBatchRefused(t *testing.T) {
	idx := newTestStoragePebbleIndex(t, pagedTextConfig("buffered"))
	putAll(t, idx, "k1", "v")
	b := storage.NewBufferedBatch(idx.storage, func([]storage.BufferedOp) error { return nil })
	t.Cleanup(func() { _ = b.Close() })
	if err := b.Set(idx.buildKey([]byte("v"), []byte("k2")), nil); err != nil {
		t.Fatalf("stage an entry in the batch: %v", err)
	}

	page, err := idx.PageFrom(b, nil, nil, nil, 5, nil)
	var ue *PageUnsupportedError
	if !errors.As(err, &ue) || ue.IndexName != "buffered" || !strings.Contains(ue.Reason, "bounded range") {
		t.Fatalf("buffered batch: page = %+v, err = %v, want *PageUnsupportedError for index \"buffered\" naming the bounded range", page, err)
	}
	if page != nil {
		t.Fatalf("buffered batch: a refused page returned %+v", page)
	}
}

// TestPage_RefusalNamesRecordedEncoding: a text index whose definition
// records an encoding other than TextEncodingVersion is refused with a
// *PageUnsupportedError naming the index and the encoding version it
// records (SPEC row index-paging), and the encoding is checked before the
// reader, so an unbounded reader does not hide it.
func TestPage_RefusalNamesRecordedEncoding(t *testing.T) {
	for _, version := range []int{0, TextEncodingVersion + 1} {
		t.Run(fmt.Sprintf("version-%d", version), func(t *testing.T) {
			name := fmt.Sprintf("text-v%d", version)
			cfg := normalConfig(name)
			cfg.TextEncoding = version
			idx := newTestStoragePebbleIndex(t, cfg)
			putAll(t, idx, "k1", "a")
			for reader, r := range map[string]storage.Reader{"bounded": idx.storage, "unbounded": unboundedReader{idx.storage}} {
				_, err := idx.PageFrom(r, nil, nil, nil, 5, nil)
				var ue *PageUnsupportedError
				if !errors.As(err, &ue) || ue.IndexName != name {
					t.Fatalf("%s reader: err = %v, want *PageUnsupportedError for %q", reader, err, name)
				}
				if want := fmt.Sprintf("encoding version %d,", version); !strings.Contains(ue.Reason, want) {
					t.Fatalf("%s reader: reason %q does not name the recorded %q", reader, ue.Reason, want)
				}
			}
		})
	}
}

// TestPageFrom_ClosedMemorySnapshot: a page read from a memory snapshot that
// is already closed fails with the closure, never an empty final page.
func TestPageFrom_ClosedMemorySnapshot(t *testing.T) {
	mem := memory.NewStorage()
	t.Cleanup(func() { _ = mem.Close() })
	idx, err := NewStoragePebbleIndex(mem, pagedTextConfig("closed"), testLogger(t))
	if err != nil {
		t.Fatalf("NewStoragePebbleIndex: %v", err)
	}
	putAll(t, idx, "k1", "v")
	snap, err := mem.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if page, err := idx.PageFrom(snap, nil, nil, nil, 5, nil); err != nil || len(page.Entries) != 1 {
		t.Fatalf("open snapshot: page = %+v, err = %v; want k1", page, err)
	}
	_ = snap.Close()

	page, err := idx.PageFrom(snap, nil, nil, nil, 5, nil)
	var ce *storage.ClosedError
	if !errors.As(err, &ce) {
		t.Fatalf("closed snapshot: page = %+v, err = %v; want *storage.ClosedError", page, err)
	}
}
