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
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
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
// are not shown to the caller and more follow, the sealed key of the next
// entry (see PageFrom). It is nil when the page returns nothing and has no point to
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
// stored entry, sealed, to continue at rather than after (encodeSeekPosition).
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

// pageSeekKey seals the seek positions this process returns
// (encodeSeekPosition). It is drawn at random the first time a seek position
// is sealed or opened and is never stored or sent: a seek position names a
// stored entry the caller may not see, so it carries that entry's key only
// sealed. A seek position sealed by another process, or by this one before
// it restarted, fails to open and is refused with *InvalidPagePositionError.
var pageSeekKey = sync.OnceValues(aesgcm.GenerateKey)

// seekPointPad is the multiple of bytes the sealed body of a seek position is
// padded to, so that its length tells little of the length of the key it
// names.
const seekPointPad = 64

// encodeSeekPosition returns the page position of the stored entry key next
// of idx, the first entry a page did not read, for a page whose last entries
// read were hidden from the caller. The next page starts at next, past every
// entry this page read. The key is sealed with AES-256-GCM under pageSeekKey,
// the header (layout, index name and encoding) bound as associated data, and
// padded to a multiple of seekPointPad: the position holds no byte of next,
// nor of the hidden entries before it, in the clear.
func (idx *StoragePebbleIndex) encodeSeekPosition(next []byte) ([]byte, error) {
	key, err := pageSeekKey()
	if err != nil {
		return nil, err
	}
	point := next[len(idx.buildIndexPrefix()):]
	plain := make([]byte, 0, binary.MaxVarintLen64+len(point)+seekPointPad)
	plain = binary.AppendUvarint(plain, uint64(len(point)))
	plain = append(plain, point...)
	if r := len(plain) % seekPointPad; r != 0 {
		plain = append(plain, make([]byte, seekPointPad-r)...)
	}
	header := idx.appendPositionHeader(nil, pageSeekPositionVersion)
	sealed, err := aesgcm.EncryptWithAAD(key, plain, header)
	if err != nil {
		return nil, err
	}
	return append(header, sealed...), nil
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
// exist any more, or the entry a seek position names. ok is false unless pos
// is a position of this index (decodePosition, decodeSeekPosition).
func (idx *StoragePebbleIndex) positionLowerBound(pos []byte) ([]byte, bool) {
	if term, key, ok := idx.decodePosition(pos); ok {
		return append(idx.buildKey(term, key), 0x00), true
	}
	return idx.decodeSeekPosition(pos)
}

// positionEntry returns the term and record key of the entry pos names: the
// entry of an entry position, or the stored entry of a seek position. ok is
// false unless pos is a position of this index (positionLowerBound).
func (idx *StoragePebbleIndex) positionEntry(pos []byte) (term, key []byte, ok bool) {
	if term, key, ok := idx.decodePosition(pos); ok {
		return term, key, true
	}
	stored, ok := idx.decodeSeekPosition(pos)
	if !ok {
		return nil, nil, false
	}
	term, key, err := idx.parseKey(stored)
	if err != nil {
		return nil, nil, false
	}
	return term, key, true
}

// decodeSeekPosition reverses encodeSeekPosition: it returns the stored key
// the position names. ok is false unless pos is a seek position of this
// index, by name, in its current encoding, sealed by this process, whose
// body is canonical: a key length, that many bytes and nothing but zero
// padding to a multiple of seekPointPad, naming a key past the index's
// prefix that parses as an entry with a canonical term.
func (idx *StoragePebbleIndex) decodeSeekPosition(pos []byte) ([]byte, bool) {
	layout, sealed, ok := idx.positionBody(pos)
	if !ok || layout != pageSeekPositionVersion {
		return nil, false
	}
	key, err := pageSeekKey()
	if err != nil {
		return nil, false
	}
	header := pos[:len(pos)-len(sealed)]
	plain, err := aesgcm.DecryptWithAAD(key, sealed, header)
	if err != nil || len(plain) == 0 || len(plain)%seekPointPad != 0 {
		return nil, false
	}
	n, w := binary.Uvarint(plain)
	if w <= 0 || n == 0 || n > uint64(len(plain)-w) {
		return nil, false
	}
	point, pad := plain[w:w+int(n)], plain[w+int(n):]
	if len(pad) >= seekPointPad || len(bytes.Trim(pad, "\x00")) != 0 {
		return nil, false
	}
	stored := append(idx.buildIndexPrefix(), point...)
	term, _, err := idx.parseKey(stored)
	if err != nil || !idx.canonicalTerm(term) {
		return nil, false
	}
	return stored, true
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
// follow, the position is a seek position: the next entry, sealed so that it
// carries no byte of that entry or of the hidden ones before it in the clear
// (encodeSeekPosition). The next page starts at that entry, after every entry
// this page read, and a walk progresses past any run of hidden entries, however
// long, in pages of at most limit+1 reads. A page may therefore hold fewer
// than limit entries, or none, while More is true.
//
// Entries with one value are stored by record key followed by its four-byte
// big-endian length (buildKey). That is key order, except that a key K+s
// that extends a key K is stored before K when s, followed by the length of
// K+s, sorts below the length of K: s starts with a zero byte, or K+s is at
// least 2^24 bytes long. Entries of one value are returned in record-key
// order, bytewise (SPEC row index-paging), so a page compares each entry it
// reads, the one past its limit included, with the entry read before it --
// for the first, the entry its position names -- and a stored order that is
// not key order is refused with *PageUnsupportedError, never returned: no
// page returns two entries of one value out of key order, nor an entry a
// later page would have to precede (#2625, Codex P1 page.go:448). Its
// position names the stored entry, so the next page starts just past it:
// walking the pages returns every entry exactly once.
//
// Every entry the page reads, the one past its limit included, must be an
// index key whose term is canonical (canonicalTerm), so that a page never
// returns a position its own decoder refuses; an entry that is not fails the
// page with a storage error.
//
// The position names its index and that index's encoding beside the entry
// (encodePosition, encodeSeekPosition); an after that is not a position of
// this index, in its current encoding, with a canonical term, or a seek
// position this process did not seal, is refused with
// *InvalidPagePositionError.
func (idx *StoragePebbleIndex) PageFrom(reader storage.Reader, start, end, after []byte, limit int, skip func(key []byte) bool) (*Page, error) {
	if err := ValidatePageLimit(limit); err != nil {
		return nil, err
	}
	// A text index whose definition records an encoding other than
	// TextEncodingVersion stores entries that do not sort by value: the
	// legacy encoding stores the raw value followed by ':', so "a0:" sorts
	// before "a:" and an exclusive end drops values it should keep. Such an
	// index is refused, naming the encoding its definition records, until it
	// is rebuilt with TextEncodingVersion (SPEC row index-paging). This is a
	// property of the index, so it is checked before the reader's.
	if idx.config.ValueType != IndexValueTypeNumeric && !idx.config.OrdersText() {
		return nil, &PageUnsupportedError{IndexName: idx.config.Name, Reason: fmt.Sprintf("its text entries are recorded at encoding version %d, which does not sort by value; rebuild the index at encoding version %d", idx.config.TextEncoding, TextEncodingVersion)}
	}
	// A reader that loads or enumerates its range before the first step
	// would read every matching entry, however small the limit: refuse it.
	if !storage.IteratesBounded(reader) {
		return nil, &PageUnsupportedError{IndexName: idx.config.Name, Reason: "its storage cannot read a bounded range"}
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
	// prevTerm and prevKey are the entry read before the next one: the one
	// the position names, then each entry the page reads.
	var prevTerm, prevKey []byte
	if after != nil {
		afterKey, ok := idx.positionLowerBound(after)
		if !ok {
			return nil, &InvalidPagePositionError{IndexName: idx.config.Name}
		}
		if bytes.Compare(afterKey, lowerBound) > 0 {
			lowerBound = afterKey
		}
		prevTerm, prevKey, ok = idx.positionEntry(after)
		if !ok {
			return nil, &InvalidPagePositionError{IndexName: idx.config.Name}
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
	// Whether the last entry read is hidden from the caller.
	lastHidden := false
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
		if bytes.Equal(fieldValue, prevTerm) && bytes.Compare(entityKey, prevKey) < 0 {
			return nil, &PageUnsupportedError{IndexName: idx.config.Name, Reason: "two records of one value have keys its stored order does not keep in key order (a key that extends another with a zero byte, or one of 2^24 bytes or more)"}
		}
		prevTerm, prevKey = fieldValue, entityKey
		if read == limit {
			page.More = true
			if lastHidden {
				// Past the hidden entries just read, naming none of
				// them, nor this one, in the clear.
				pos, err := idx.encodeSeekPosition(key)
				if err != nil {
					idx.metrics.errors.Inc()
					return nil, errors.Wrapf(err, errors.ErrInternal, "index.StoragePebbleIndex.PageFrom", "cannot seal the page position of index %q", idx.config.Name)
				}
				page.Position = pos
			}
			break
		}
		read++
		if skip != nil && skip(entityKey) {
			lastHidden = true
			continue
		}
		lastHidden = false
		page.Position = idx.encodePosition(fieldValue, entityKey)
		page.Entries = append(page.Entries, PageEntry{Value: idx.entryValue(fieldValue), Key: entityKey})
	}
	if err := iter.Error(); err != nil {
		idx.metrics.errors.Inc()
		return nil, errors.Wrapf(err, errors.ErrStorage, "index.StoragePebbleIndex.PageFrom", "iterator error on index %q", idx.config.Name)
	}
	return page, nil
}
