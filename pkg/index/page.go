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

// Page is one page of an index. Entries are in value order, then key order.
// Position is the position of the last entry the page returns, to pass as
// After for the next page; it is nil when the page returns nothing. More
// reports whether the page stopped at its limit with at least one further
// entry to read in the requested range.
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

// PageHiddenEntriesError refuses a page whose limit is used up by entries the
// caller is never shown (system keys) while more entries follow: no position
// past them can be returned without naming a hidden entry. A larger limit
// can pass them.
type PageHiddenEntriesError struct {
	IndexName string
	Limit     int
}

// Error implements error.
func (e *PageHiddenEntriesError) Error() string {
	return fmt.Sprintf("index %q: the next %d entries are not shown to this caller; a page with a larger limit can pass them", e.IndexName, e.Limit)
}

// keyOrderUnsafe reports whether the record key may be stored out of key
// order among the entries of its value. Entries with one value are stored by
// record key followed by its four-byte big-endian length (buildKey). Two keys
// where neither extends the other are stored in key order; a key K+s that
// extends K is stored before K only when s, followed by the length of K+s,
// sorts below the length of K. For a K shorter than 2^24 bytes that length
// starts with a zero byte, so s starts with one: every key stored ahead of a
// key it follows in key order holds a zero byte or is at least 2^24 bytes
// long. A page that refuses each such key as soon as it reads one therefore
// never returns an entry out of key order, nor one before an entry that key
// order puts first, on this page or a later one.
func keyOrderUnsafe(key []byte) bool {
	return len(key) >= 1<<24 || bytes.IndexByte(key, 0x00) >= 0
}

// ValidatePageLimit returns *PageLimitError unless 1 <= limit <= MaxPageLimit.
func ValidatePageLimit(limit int) error {
	if limit < 1 || limit > MaxPageLimit {
		return &PageLimitError{Limit: limit, Max: MaxPageLimit}
	}
	return nil
}

// pagePositionVersion is the layout of a page position (encodePosition).
const pagePositionVersion = 1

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
	kind, version := idx.positionEncoding()
	buf := make([]byte, 0, 1+2*binary.MaxVarintLen64+len(idx.config.Name)+2+len(fieldValue)+len(entityKey)+binary.MaxVarintLen64)
	buf = append(buf, pagePositionVersion)
	buf = binary.AppendUvarint(buf, uint64(len(idx.config.Name)))
	buf = append(buf, idx.config.Name...)
	buf = append(buf, kind)
	buf = binary.AppendUvarint(buf, version)
	buf = binary.AppendUvarint(buf, uint64(len(fieldValue)))
	buf = append(buf, fieldValue...)
	buf = append(buf, entityKey...)
	return buf
}

// decodePosition reverses encodePosition. ok is false unless pos is a
// position of this index, by name, in its current encoding.
func (idx *StoragePebbleIndex) decodePosition(pos []byte) (fieldValue, entityKey []byte, ok bool) {
	if len(pos) == 0 || pos[0] != pagePositionVersion {
		return nil, nil, false
	}
	rest := pos[1:]
	n, w := binary.Uvarint(rest)
	if w <= 0 || n > uint64(len(rest)-w) {
		return nil, nil, false
	}
	rest = rest[w:]
	if string(rest[:n]) != idx.config.Name {
		return nil, nil, false
	}
	rest = rest[n:]
	kind, version := idx.positionEncoding()
	if len(rest) == 0 || rest[0] != kind {
		return nil, nil, false
	}
	rest = rest[1:]
	v, w := binary.Uvarint(rest)
	if w <= 0 || v != version {
		return nil, nil, false
	}
	rest = rest[w:]
	n, w = binary.Uvarint(rest)
	if w <= 0 || n > uint64(len(rest)-w) {
		return nil, nil, false
	}
	rest = rest[w:]
	term, key := rest[:n], rest[n:]
	// The entry need not exist any more, so a page can continue after a
	// deleted one, but it must be one this index could hold and a page could
	// return: a canonical term in the index's encoding, and a record key a
	// page does not refuse (keyOrderUnsafe).
	if !idx.canonicalTerm(term) || keyOrderUnsafe(key) {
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
// such an entry is read and counted against the limit, but the position never
// names it: it stays at the last entry the page returns, so the next page
// reads the hidden entries after it again. A page may therefore hold fewer
// than limit entries while More is true; a page that reads only hidden
// entries while more follow is refused with *PageHiddenEntriesError.
//
// Entries with one value are stored by record key and its length, which is
// not key order for a key that holds a zero byte (keyOrderUnsafe): a page
// that reads an entry with such a key, the entry past its limit included, is
// refused with *PageUnsupportedError, so no page returns an entry out of key
// order.
//
// The position names its index and that index's encoding beside the entry
// (encodePosition); an after that is not a position of this index, in its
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
		afterValue, afterEntity, ok := idx.decodePosition(after)
		if !ok {
			return nil, &InvalidPagePositionError{IndexName: idx.config.Name}
		}
		// The smallest key strictly greater than the position's entry, which
		// need not exist any more.
		afterKey := append(idx.buildKey(afterValue, afterEntity), 0x00)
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
	hidden := false
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		key := iter.Key()
		fieldValue, entityKey, err := idx.parseKey(key)
		if err != nil {
			idx.metrics.errors.Inc()
			return nil, errors.Wrapf(err, errors.ErrStorage, "index.StoragePebbleIndex.PageFrom", "index %q holds an unreadable entry", idx.config.Name)
		}
		// Checked for the entry past the limit too, so a walk stops at the
		// first such key it reaches.
		if keyOrderUnsafe(entityKey) {
			return nil, &PageUnsupportedError{IndexName: idx.config.Name, Reason: "it holds a record key with a zero byte, which is not stored in key order"}
		}
		if read == limit {
			page.More = true
			break
		}
		read++
		if skip != nil && skip(entityKey) {
			// Never a position: it would carry the hidden key and value.
			hidden = true
			continue
		}
		page.Position = idx.encodePosition(fieldValue, entityKey)
		page.Entries = append(page.Entries, PageEntry{Value: idx.entryValue(fieldValue), Key: entityKey})
	}
	if err := iter.Error(); err != nil {
		idx.metrics.errors.Inc()
		return nil, errors.Wrapf(err, errors.ErrStorage, "index.StoragePebbleIndex.PageFrom", "iterator error on index %q", idx.config.Name)
	}
	// A page that read only hidden entries and has more to read cannot name
	// a position past them without exposing one: fail closed.
	if hidden && page.More && len(page.Entries) == 0 {
		return nil, &PageHiddenEntriesError{IndexName: idx.config.Name, Limit: limit}
	}
	return page, nil
}
