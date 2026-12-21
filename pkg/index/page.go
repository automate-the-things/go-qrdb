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
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// MaxPageLimit is the largest limit one index page accepts (SPEC row
// index-paging). A larger limit, or a limit of zero or less, is refused with
// *PageLimitError before anything is read.
const MaxPageLimit = 1000

// IndexPageRequest reads one page of an index (SPEC row index-paging).
//
// Start and End bound the indexed values to the half-open interval
// [Start, End); nil leaves a side open, as for IndexScanRequest. After is the
// Position a previous page returned, or nil for the first page. Limit is the
// most entries the page returns; the page reads at most Limit+1 index
// entries, however many match.
type IndexPageRequest struct {
	IndexName string
	Start     []byte
	End       []byte
	After     []byte
	Limit     int
}

// PageEntry is one index entry of a page: the indexed value, in the form
// Scan reports it, and the key of the record that holds it.
type PageEntry struct {
	Value string
	Key   []byte
}

// Page is one page of an index. Entries are in value order, then in the
// order the index stores the record keys of one value (see PageFrom).
// Position is where the next page continues, to pass as After: the position
// of the last entry the page returns or, when the last entries the page read
// are not shown to the caller and more follow, a point just past them (see
// PageFrom). It is nil when the page returns nothing and has no point to
// continue from. More reports whether the page stopped at its limit with at
// least one further entry to read in the requested range.
type Page struct {
	Entries  []PageEntry
	Position []byte
	More     bool
}

// PageLimitError refuses a page whose limit is zero or less, or above the
// server's maximum.
type PageLimitError struct {
	Limit int
	Max   int
}

// Error implements error.
func (e *PageLimitError) Error() string {
	return fmt.Sprintf("index page limit %d is outside 1..%d", e.Limit, e.Max)
}

// InvalidPagePositionError refuses a page whose After position is not a
// position of the named index.
type InvalidPagePositionError struct {
	IndexName string
}

// Error implements error.
func (e *InvalidPagePositionError) Error() string {
	return fmt.Sprintf("index %q: page position is not a position of this index", e.IndexName)
}

// PageUnsupportedError refuses a page on an index that cannot read a bounded
// page. It is a refusal, never a fallback to a full scan.
type PageUnsupportedError struct {
	IndexName string
	// Reason says why, when known.
	Reason string
}

// Error implements error.
func (e *PageUnsupportedError) Error() string {
	if e.Reason == "" {
		return fmt.Sprintf("index %q cannot be read one page at a time", e.IndexName)
	}
	return fmt.Sprintf("index %q cannot be read one page at a time: %s", e.IndexName, e.Reason)
}

// ValidatePageLimit returns *PageLimitError unless 1 <= limit <= MaxPageLimit.
func ValidatePageLimit(limit int) error {
	if limit < 1 || limit > MaxPageLimit {
		return &PageLimitError{Limit: limit, Max: MaxPageLimit}
	}
	return nil
}

// pagePositionVersion is the layout of a page position that names an entry
// (encodePosition).
const pagePositionVersion = 1

// pageSeekPositionVersion is the layout of a page position that names a
// point between two stored entries rather than an entry (encodeSeekPosition).
const pageSeekPositionVersion = 2

// positionEncoding names how idx stores its terms: numeric (1) or text (0),
// and that kind's encoding version. A position taken under another encoding
// names no place in the index's current entries.
func (idx *StoragePebbleIndex) positionEncoding() (kind byte, version uint64) {
	if idx.config.ValueType == IndexValueTypeNumeric {
		return 1, uint64(idx.config.EncodingVersion)
	}
	return 0, uint64(idx.TextEncoding())
}

// encodePosition returns the page position of the entry (fieldValue,
// entityKey) of idx: the layout version, the index name, its encoding, the
// stored term and the record key. Binding the name and encoding lets
// decodePosition refuse a position taken from another index.
func (idx *StoragePebbleIndex) encodePosition(fieldValue, entityKey []byte) []byte {
	buf := make([]byte, 0, 1+3*binary.MaxVarintLen64+len(idx.config.Name)+1+len(fieldValue)+len(entityKey))
	buf = idx.appendPositionHeader(buf, pagePositionVersion)
	buf = binary.AppendUvarint(buf, uint64(len(fieldValue)))
	buf = append(buf, fieldValue...)
	buf = append(buf, entityKey...)
	return buf
}

// encodeSeekPosition returns the page position of a point just past the
// stored entry key last and at or before the stored entry key next, both
// keys of idx with last < next: the shortest such key, which is next cut
// just past the first byte where it differs from last. A page that read the
// entry last and stops before next continues there, so its next page starts
// at next without the position naming either entry: it holds only the bytes
// last and next share and one byte of next.
func (idx *StoragePebbleIndex) encodeSeekPosition(last, next []byte) []byte {
	n := 0
	for n < len(last) && n < len(next) && last[n] == next[n] {
		n++
	}
	point := next[len(idx.buildIndexPrefix()) : n+1]
	buf := make([]byte, 0, 1+2*binary.MaxVarintLen64+len(idx.config.Name)+1+len(point))
	buf = idx.appendPositionHeader(buf, pageSeekPositionVersion)
	return append(buf, point...)
}

// appendPositionHeader appends the header every page position of idx starts
// with: the layout, the index name and the index's encoding.
func (idx *StoragePebbleIndex) appendPositionHeader(buf []byte, layout byte) []byte {
	kind, version := idx.positionEncoding()
	buf = append(buf, layout)
	buf = binary.AppendUvarint(buf, uint64(len(idx.config.Name)))
	buf = append(buf, idx.config.Name...)
	buf = append(buf, kind)
	return binary.AppendUvarint(buf, version)
}

// positionBody reverses appendPositionHeader: it returns the layout and the
// rest of pos. ok is false unless pos starts with a header of this index, by
// name, in its current encoding.
func (idx *StoragePebbleIndex) positionBody(pos []byte) (layout byte, body []byte, ok bool) {
	if len(pos) == 0 {
		return 0, nil, false
	}
	layout, rest := pos[0], pos[1:]
	n, w := binary.Uvarint(rest)
	if w <= 0 || n > uint64(len(rest)-w) {
		return 0, nil, false
	}
	rest = rest[w:]
	if string(rest[:n]) != idx.config.Name {
		return 0, nil, false
	}
	rest = rest[n:]
	kind, version := idx.positionEncoding()
	if len(rest) == 0 || rest[0] != kind {
		return 0, nil, false
	}
	rest = rest[1:]
	v, w := binary.Uvarint(rest)
	if w <= 0 || v != version {
		return 0, nil, false
	}
	return layout, rest[w:], true
}

// positionLowerBound returns the smallest stored key a page continuing from
// pos may read: just past the entry an entry position names, which need not
// exist any more, or the point a seek position names. ok is false unless pos
// is a position of this index (decodePosition, decodeSeekPosition).
func (idx *StoragePebbleIndex) positionLowerBound(pos []byte) ([]byte, bool) {
	if term, key, ok := idx.decodePosition(pos); ok {
		return append(idx.buildKey(term, key), 0x00), true
	}
	return idx.decodeSeekPosition(pos)
}

// decodeSeekPosition reverses encodeSeekPosition: it returns the stored key
// the position names. ok is false unless pos is a seek position of this
// index, by name, in its current encoding, naming a key past the index's
// prefix.
func (idx *StoragePebbleIndex) decodeSeekPosition(pos []byte) ([]byte, bool) {
	layout, point, ok := idx.positionBody(pos)
	if !ok || layout != pageSeekPositionVersion || len(point) == 0 {
		return nil, false
	}
	return append(idx.buildIndexPrefix(), point...), true
}

// decodePosition reverses encodePosition. ok is false unless pos is a
// position of this index, by name, in its current encoding.
func (idx *StoragePebbleIndex) decodePosition(pos []byte) (fieldValue, entityKey []byte, ok bool) {
	layout, rest, ok := idx.positionBody(pos)
	if !ok || layout != pagePositionVersion {
		return nil, nil, false
	}
	n, w := binary.Uvarint(rest)
	if w <= 0 || n > uint64(len(rest)-w) {
		return nil, nil, false
	}
	rest = rest[w:]
	term, key := rest[:n], rest[n:]
	// The entry need not exist any more, so a page can continue after a
	// deleted one, but it must be one this index could hold: a canonical
	// term in the index's encoding. The record key is the rest of the
	// position, any bytes at all, so it names the stored entry exactly.
	if !idx.canonicalTerm(term) {
		return nil, nil, false
	}
	return append([]byte(nil), term...), append([]byte(nil), key...), true
}

// canonicalTerm reports whether term is one idx writes for some value: a
// complete numeric term that decodes and encodes back to itself, or the text
// encoding of a value as entryTerm stores it (case folded when the index is
// not case-sensitive).
func (idx *StoragePebbleIndex) canonicalTerm(term []byte) bool {
	if idx.config.ValueType == IndexValueTypeNumeric {
		text, err := DecodeNumericValue(term)
		if err != nil {
			return false
		}
		encoded, err := EncodeNumericValue(text)
		return err == nil && bytes.Equal(encoded, term)
	}
	stored, ok := idx.entryTerm(DecodeTextValue(term))
	return ok && bytes.Equal(stored, term)
}

// Page reads one page of the index from its own storage. See PageFrom.
func (idx *StoragePebbleIndex) Page(start, end, after []byte, limit int, skip func(key []byte) bool) (*Page, error) {
	return idx.PageFrom(idx.storage, start, end, after, limit, skip)
}

// PageFrom reads one page of the index from reader: the entries with values
// in [start, end) that sort after the position after, in value order and then
// key order, at most limit of them. It reads at most limit+1 index entries.
//
// skip, when not nil, names record keys the caller never shows (system keys);
// such an entry is read and counted against the limit, but no position names
// it. When the last entry the page reads within its limit is hidden and more
// follow, the position is a point just past it and at or before the next
// entry (encodeSeekPosition), so the next page starts after every entry this
// page read, and a walk progresses past any run of hidden entries, however
// long, in pages of at most limit+1 reads. A page may therefore hold fewer
// than limit entries, or none, while More is true.
//
// Entries with one value are stored by record key followed by its four-byte
// big-endian length (buildKey). That is key order, except that a key K+s
// that extends a key K is stored before K when s, followed by the length of
// K+s, sorts below the length of K: s starts with a zero byte, or K+s is at
// least 2^24 bytes long. A page returns entries in this stored order, and its
// position names the stored entry, so the next page starts just past it:
// walking the pages returns every entry exactly once, whatever bytes its
// record keys hold.
//
// Every entry the page reads, the one past its limit included, must be an
// index key whose term is canonical (canonicalTerm), so that a page never
// returns a position its own decoder refuses; an entry that is not fails the
// page with a storage error.
//
// The position names its index and that index's encoding beside the entry or
// point (encodePosition, encodeSeekPosition); an after that is not a position of this index, in its
// current encoding, with a canonical term, is refused with
// *InvalidPagePositionError.
func (idx *StoragePebbleIndex) PageFrom(reader storage.Reader, start, end, after []byte, limit int, skip func(key []byte) bool) (*Page, error) {
	if err := ValidatePageLimit(limit); err != nil {
		return nil, err
	}
	// A reader that loads or enumerates its range before the first step
	// would read every matching entry, however small the limit: refuse it.
	if !storage.IteratesBounded(reader) {
		return nil, &PageUnsupportedError{IndexName: idx.config.Name, Reason: "its storage cannot read a bounded range"}
	}
	// The legacy text encoding stores the raw value followed by ':', which
	// does not sort by value ("a0:" sorts before "a:") and makes an exclusive
	// end drop values it should keep. Such an index is refused until it is
	// rebuilt with TextEncodingVersion.
	if idx.config.ValueType != IndexValueTypeNumeric && !idx.config.OrdersText() {
		return nil, &PageUnsupportedError{IndexName: idx.config.Name, Reason: "its text entries use the legacy encoding, which does not sort by value; rebuild the index"}
	}

	prefix := idx.buildIndexPrefix()

	lowerBound := prefix
	if start != nil {
		ns, err := idx.resolveScanBound(start, "page start")
		if err != nil {
			idx.metrics.errors.Inc()
			return nil, err
		}
		lowerBound = idx.buildScanBound(ns)
	}
	upperBound := storageIncrementBytes(prefix)
	if end != nil {
		ne, err := idx.resolveScanBound(end, "page end")
		if err != nil {
			idx.metrics.errors.Inc()
			return nil, err
		}
		upperBound = idx.buildScanBound(ne)
	}
	if after != nil {
		afterKey, ok := idx.positionLowerBound(after)
		if !ok {
			return nil, &InvalidPagePositionError{IndexName: idx.config.Name}
		}
		if bytes.Compare(afterKey, lowerBound) > 0 {
			lowerBound = afterKey
		}
	}

	page := &Page{}
	if bytes.Compare(lowerBound, upperBound) >= 0 {
		return page, nil
	}

	iter := reader.NewIterator(&storage.IteratorOptions{
		LowerBound: lowerBound,
		UpperBound: upperBound,
		OnlyKeys:   true,
	})
	defer func() { _ = iter.Close() }()

	read := 0
	// The stored key of the last entry read, while that entry is hidden.
	var hiddenKey []byte
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		key := iter.Key()
		fieldValue, entityKey, err := idx.parseKey(key)
		if err == nil && !idx.canonicalTerm(fieldValue) {
			err = errors.Newf(errors.ErrInvalidInput, "index.StoragePebbleIndex.PageFrom", "term is not one this index writes")
		}
		if err != nil {
			idx.metrics.errors.Inc()
			return nil, errors.Wrapf(err, errors.ErrStorage, "index.StoragePebbleIndex.PageFrom", "index %q holds an unreadable entry", idx.config.Name)
		}
		if read == limit {
			page.More = true
			if hiddenKey != nil {
				// Past the hidden entries just read, never naming one.
				page.Position = idx.encodeSeekPosition(hiddenKey, key)
			}
			break
		}
		read++
		if skip != nil && skip(entityKey) {
			hiddenKey = append(hiddenKey[:0], key...)
			continue
		}
		hiddenKey = nil
		page.Position = idx.encodePosition(fieldValue, entityKey)
		page.Entries = append(page.Entries, PageEntry{Value: idx.entryValue(fieldValue), Key: entityKey})
	}
	if err := iter.Error(); err != nil {
		idx.metrics.errors.Inc()
		return nil, errors.Wrapf(err, errors.ErrStorage, "index.StoragePebbleIndex.PageFrom", "iterator error on index %q", idx.config.Name)
	}
	return page, nil
}
