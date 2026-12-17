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

// Package pebbleindex is the index.Index implementation over a caller-owned
// *pebble.DB. It is a package of its own so that pkg/index, which every
// entity/DAO application compiles, does not import pebble.
package pebbleindex

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/internal/indexkey"
)

// entityKeyLenSize is the byte length of the uint32 big-endian length suffix
// that trails every entity key in a composite index key.
const entityKeyLenSize = 4

// Index is a PebbleDB-backed implementation of the index.Index interface.
// Keys are stored with the composite format:
//
//	"idx:" + name + ":" + fieldValue + ":" + entityKey + uint32BE(len(entityKey))
//
// The trailing 4-byte length suffix allows the parser to read backward and
// extract the variable-length entity key. That is generation 0, the layout
// every index has used since before generations; an index of a generation
// g >= 1 (WithGeneration) replaces the "idx:" + name + ":" part with
// "\x00idxg:" + uint32BE(len(name)) + name + uint64BE(g) + ":", in the
// reserved 0x00 namespace no user key may name. Index does not
// own the PebbleDB instance and will not close it.
//
// When valueType is index.IndexValueTypeNumeric, field values are encoded as
// order-preserving numeric terms (index.EncodeNumericValue) so that byte
// ordering matches numeric ordering. This makes range scans like [1, 222)
// correct — lexicographic comparison of raw strings would incorrectly include
// 1234.
type Index struct {
	db        *pebble.DB
	name      string
	unique    bool
	valueType index.IndexValueType
	// caseInsensitive folds string field values inside encodeValue and
	// resolveScanBound, so writes, lookups, deletes and scan bounds all live
	// in the same folded domain. Folding on only some of those paths is worse
	// than not folding at all: a lookup would answer empty with a nil error
	// over an index holding the match.
	caseInsensitive bool
	// orderText stores text entries at index.TextEncodingVersion
	// (index.EncodeTextValue), in value order; without it a text entry is the
	// raw value, as an index recorded at text encoding 0 was written.
	orderText bool
	// config is the definition the index was built from (Config).
	config index.IndexConfig
	closed atomic.Bool
	// gate, when set, admits every call that touches p.db: the in-depth
	// seal gate, so a store whose barrier seals refuses index reads and
	// writes here as well as at its own entry points. It is set once, by
	// New or NewWithConfig, and never changed.
	gate Gate
	// generation selects the key range the index lives in
	// (buildIndexPrefix): 0, the original "idx:" layout every index written
	// before generations existed uses, or a generation g >= 1 under
	// indexkey.GenerationPrefix, which a rebuild fills before it is
	// published. It is set once, by New or NewWithConfig, and never changed.
	generation uint64
}

// Pass is one call a Gate admitted. Readable is re-run while the call
// traverses the database and once before it returns, so a seal that lands
// mid-call refuses it with no keys. Writable is run immediately before
// every change the call makes (a Set, a Delete, a batch commit, or a write
// staged into a caller's batch), so a call the barrier sealed under writes
// nothing, even once that seal has ended. Each returns nil to continue, or
// an error the method returns unchanged. Done ends the call; it is called exactly
// once. *pebble.Admission (pkg/storage/pebble) implements it.
type Pass interface {
	Readable() error
	Writable() error
	Done()
}

// Gate is a seal gate every key-touching Index method enters after the
// closed check and before any database access. Enter admits the call, or
// refuses it with an error the method returns unchanged. The admission
// spans the call's whole database access, so a seal's drain waits for an
// admitted call while a call made after the gate closed is refused.
type Gate interface {
	Enter() (Pass, error)
	// Issued reports whether pass is an admission this gate issued whose
	// Done has not run. Only then does a view Admitted returns run its
	// calls under pass instead of entering the gate.
	Issued(pass Pass) bool
}

// options is the construction config an Option sets. It is private to New
// and NewWithConfig, which copy it into the Index they return: an Option
// never reaches a live Index.
type options struct {
	gate       Gate
	generation uint64
}

// Option configures an Index at construction.
type Option func(*options)

// WithGate makes every key-touching method enter g after the closed check
// and before any database access (see Gate).
func WithGate(g Gate) Option {
	return func(o *options) { o.gate = g }
}

// WithGeneration places the index's keys in generation gen
// (GenerationRange). Without it the index is generation 0, the original
// layout.
func WithGeneration(gen uint64) Option {
	return func(o *options) { o.generation = gen }
}

// GenerationRange returns the half-open key range [start, end) holding
// every key of generation gen of the index named name: the original
// "idx:" + name + ":" range for generation 0, the generation's own range
// under "\x00idxg:" otherwise. A range never holds another generation's keys or
// another index's keys of a generation >= 1.
func GenerationRange(name string, gen uint64) (start, end []byte) {
	if gen == 0 {
		start = []byte(indexkey.Prefix + name + indexkey.Separator)
	} else {
		start = indexkey.GenerationIndexPrefix(name, gen)
	}
	return start, indexkey.Successor(start)
}

// GenerationsRange returns the half-open key range [start, end) holding the
// keys of every generation >= 1 of the index named name, and of no other
// index.
func GenerationsRange(name string) (start, end []byte) {
	start = indexkey.GenerationNamePrefix(name)
	return start, indexkey.Successor(start)
}

// LatestGeneration returns the highest generation >= 1 of the index named
// name that r holds a key of, or 0 when it holds none.
func LatestGeneration(r pebble.Reader, name string) (uint64, error) {
	start, end := GenerationsRange(name)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return 0, err
	}
	var gen uint64
	if iter.Last() {
		gen, _ = indexkey.ParseGeneration(name, iter.Key())
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return 0, err
	}
	return gen, iter.Close()
}

// IsGenerationKey reports whether k is a key of some generation g >= 1 of
// any index or a generation state record (GenerationStateKey). Both lie in
// the reserved 0x00 namespace.
func IsGenerationKey(k []byte) bool { return indexkey.IsGenerationKey(k) }

// AllGenerationsRange returns the half-open key range [start, end) holding
// the keys of every generation g >= 1 of every index, and no state record.
func AllGenerationsRange() (start, end []byte) {
	start = []byte(indexkey.GenerationPrefix)
	return start, indexkey.Successor(start)
}

// ParseGenerationKey returns the index name and the generation of key, a
// key of some generation g >= 1 of any index, and false when key is not
// one.
func ParseGenerationKey(key []byte) (string, uint64, bool) {
	return indexkey.ParseGenerationKey(key)
}

// GenerationStateKey returns the key of the generation state record of the
// index named name.
func GenerationStateKey(name string) []byte { return indexkey.GenerationStateKey(name) }

// GenerationState is the generation state record of one index name: the
// generation its published index lives in (0 for the original layout or
// none published), and the highest generation any create of the name has
// built, published or not, so the next build picks a generation above it.
type GenerationState struct {
	Published uint64
	High      uint64
}

// generationStateSize is the width of an encoded GenerationState.
const generationStateSize = 16

// Encode returns st's record value: Published then High, each uint64BE.
func (st GenerationState) Encode() []byte {
	b := make([]byte, 0, generationStateSize)
	for _, v := range []uint64{st.Published, st.High} {
		for shift := 56; shift >= 0; shift -= 8 {
			b = append(b, byte(v>>uint(shift)))
		}
	}
	return b
}

// ErrGenerationState is the error ReadGenerationState returns for a state
// record whose value is not an encoded GenerationState.
var ErrGenerationState = errors.New("pebbleindex: malformed generation state record")

// ReadGenerationState returns the generation state record of the index
// named name that r holds, and false when r holds none.
func ReadGenerationState(r pebble.Reader, name string) (GenerationState, bool, error) {
	val, closer, err := r.Get(GenerationStateKey(name))
	if errors.Is(err, pebble.ErrNotFound) {
		return GenerationState{}, false, nil
	}
	if err != nil {
		return GenerationState{}, false, err
	}
	defer func() { _ = closer.Close() }()
	if len(val) != generationStateSize {
		return GenerationState{}, false, ErrGenerationState
	}
	var st GenerationState
	for i, c := range val {
		if i < 8 {
			st.Published = st.Published<<8 | uint64(c)
		} else {
			st.High = st.High<<8 | uint64(c)
		}
	}
	return st, true, nil
}

// Generation returns the generation the index's keys live in
// (WithGeneration).
func (p *Index) Generation() uint64 {
	return p.generation
}

// gateStride is how many keys a traversal reads between two re-checks of
// its pass; every traversal re-checks once more before it returns.
const gateStride = 64

// getAllSortedHook, when set by a test, runs in getAll right after the
// sort. Nil in production.
var getAllSortedHook func()

// admitAll is the check of a call no gate admitted: it refuses nothing.
func admitAll() error { return nil }

// enter admits one call through the gate and returns the call's checks,
// and the release that ends it.
// An index without a gate admits every call.
func (p *Index) enter() (call, func(), error) {
	if p.gate == nil {
		return call{readable: admitAll, writable: admitAll}, func() {}, nil
	}
	pass, err := p.gate.Enter()
	if err != nil {
		return call{}, nil, err
	}
	return call{readable: pass.Readable, writable: pass.Writable}, pass.Done, nil
}

// call is one admitted call: the checks it runs and where it reads and
// writes. A nil batch is p.db itself, each write durable on its own. A
// batch is a caller's indexed batch: the call reads through it and stages
// its writes into it, so they commit, or are dropped, with the caller's
// own writes.
type call struct {
	readable func() error
	writable func() error
	batch    *pebble.Batch
}

// iterErr is the error a call reports for err, an iterator's: the pass's
// refusal when it refuses now, since a seal landing while a read is in
// flight can fail the read itself and the caller must see the seal, not
// an I/O error; err otherwise.
func (c call) iterErr(err error) error {
	if rerr := c.readable(); rerr != nil {
		return rerr
	}
	return err
}

// newIter opens an iterator where c reads.
func (p *Index) newIter(c call, o *pebble.IterOptions) (*pebble.Iterator, error) {
	var (
		iter *pebble.Iterator
		err  error
	)
	if c.batch != nil {
		iter, err = c.batch.NewIter(o)
	} else {
		iter, err = p.db.NewIter(o)
	}
	if err != nil {
		return nil, c.iterErr(err)
	}
	return iter, nil
}

// set writes key where c writes, once c's write check passes.
func (p *Index) set(c call, key []byte) error {
	if err := c.writable(); err != nil {
		return err
	}
	if c.batch != nil {
		return c.batch.Set(key, nil, nil)
	}
	return p.db.Set(key, nil, pebble.Sync)
}

// del deletes key where c writes, once c's write check passes.
func (p *Index) del(c call, key []byte) error {
	if err := c.writable(); err != nil {
		return err
	}
	if c.batch != nil {
		return c.batch.Delete(key, nil)
	}
	return p.db.Delete(key, pebble.Sync)
}

// New creates a new PebbleDB-backed index with the given name. The caller
// retains ownership of the PebbleDB instance. Returns an index.NilDBError if
// db is nil or an index.EmptyNameError if name is empty.
//
// When valueType is index.IndexValueTypeNumeric, field values are stored as
// order-preserving numeric terms (index.EncodeNumericValue) at
// index.NumericEncodingVersion: the caller is creating the index now, not
// restoring a recorded definition.
func New(db *pebble.DB, name string, unique bool, valueType index.IndexValueType, opts ...Option) (*Index, error) {
	return NewWithConfig(db, name, index.IndexConfig{
		Unique:          unique,
		ValueType:       valueType,
		EncodingVersion: index.NumericEncodingVersion,
		CaseSensitive:   true,
	}, opts...)
}

// NewWithConfig creates a new PebbleDB-backed index configured by config.
// Unique, ValueType and CaseSensitive are the meaningful fields.
//
// Note config.CaseSensitive is named for the DEFAULT, so its zero value folds
// case. Callers that mean "the ordinary index" must set it to true, which is
// what New does.
//
// CaseSensitive is ignored for a numeric index: its values are parsed as
// numbers and encoded to numeric terms in which case has no meaning. A numeric
// config must state EncodingVersion; a stale one is an index.StaleEncodingError.
func NewWithConfig(db *pebble.DB, name string, config index.IndexConfig, opts ...Option) (*Index, error) {
	if db == nil {
		return nil, &index.NilDBError{}
	}
	if name == "" {
		return nil, &index.EmptyNameError{}
	}
	if err := config.CheckEncoding(); err != nil {
		return nil, err
	}
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	return &Index{
		db:              db,
		name:            name,
		unique:          config.Unique,
		valueType:       config.ValueType,
		caseInsensitive: !config.CaseSensitive && config.ValueType != index.IndexValueTypeNumeric,
		gate:            o.gate,
		generation:      o.generation,
		orderText:       config.OrdersText(),
		config:          config,
	}, nil
}

// Config returns the definition the index was built from, so a re-create
// that rebuilds it can keep that definition.
func (idx *Index) Config() index.IndexConfig {
	return idx.config
}

// AtGeneration returns a new Index over p's database with p's name,
// configuration and gate whose keys live in generation gen. p is
// unchanged; the caller closes it once nothing uses it.
func (p *Index) AtGeneration(gen uint64) *Index {
	return &Index{
		db:              p.db,
		name:            p.name,
		unique:          p.unique,
		valueType:       p.valueType,
		caseInsensitive: p.caseInsensitive,
		orderText:       p.orderText,
		config:          p.config,
		gate:            p.gate,
		generation:      gen,
	}
}

// encodeValue encodes a raw field value according to the index value type.
// Returns the encoded value and true on success. Returns nil and false when
// the value cannot be encoded (e.g. a non-numeric string for a numeric index);
// callers must skip the index entry in that case.
func (p *Index) encodeValue(raw []byte) ([]byte, bool) {
	if p.valueType != index.IndexValueTypeNumeric {
		return p.textTerm(raw), true
	}
	encoded, err := index.EncodeNumericValue(string(raw))
	if err != nil {
		return nil, false
	}
	return encoded, true
}

// textTerm is the stored form of a text value: folded for a case-insensitive
// index, then, at index.TextEncodingVersion, encoded as the string member of
// a compound key. That encoding is prefix-free and order-preserving, so a
// value's entries share a prefix no other value's entries carry, and a scan
// bound encoded the same way is compared by value: a bound of "a" sits
// below every entry of "a" and above every entry of a smaller value. The
// exclusivity marker (a trailing 0x00, see resolveScanBound) needs no
// special case there, since "a\x00" is the least value above "a".
func (p *Index) textTerm(raw []byte) []byte {
	if p.caseInsensitive {
		raw = []byte(strings.ToLower(string(raw)))
	}
	if p.orderText {
		return index.EncodeTextValue(raw)
	}
	return raw
}

// resolveScanBound encodes a Scan boundary value produced by the query
// planner. For a case-insensitive string index the bound is folded the same
// way encodeValue folds a stored term, so the two are compared in one domain;
// without that an upper bound of "M" would exclude every folded term, since
// 'm' > 'M' in byte order. For other string indexes the raw bytes are used
// unchanged: this also covers
// the exclusivity marker convention used by pkg/sql/provider/range_translator.go,
// where a trailing 0x00 byte is appended to a bound to advance it past the
// exact value it was derived from — lexicographic byte comparison already
// makes this correct for raw string keys.
//
// For numeric indexes the marker is resolved after encoding, in the term
// domain; see ResolveNumericScanBound.
//
// Returns an index.InvalidNumericBoundError when a numeric bound cannot be parsed.
// This must be treated as a hard failure by callers, never silently mapped
// to an empty result: a malformed bound is a caller error, not "no matches".
func (p *Index) resolveScanBound(raw []byte, op string) ([]byte, error) {
	if p.valueType != index.IndexValueTypeNumeric {
		return p.textTerm(raw), nil
	}
	return index.ResolveNumericScanBound(raw, p.name, op)
}

// decodeValue reverses the encoding applied by encodeValue. For numeric
// indexes it converts the term back to its canonical decimal text.
func (p *Index) decodeValue(encoded []byte) string {
	if p.valueType != index.IndexValueTypeNumeric {
		if p.orderText {
			return string(index.DecodeTextValue(encoded))
		}
		return string(encoded)
	}
	s, err := index.DecodeNumericValue(encoded)
	if err != nil {
		return string(encoded)
	}
	return s
}

// TextEncoding returns the text entry encoding the index stores its entries
// at; see index.TextEncodingOf.
func (p *Index) TextEncoding() int {
	if p.orderText {
		return index.TextEncodingVersion
	}
	return 0
}

// Name returns the index name.
func (p *Index) Name() string {
	return p.name
}

// IsUnique returns true if the index enforces a unique constraint.
func (p *Index) IsUnique() bool {
	return p.unique
}

// Put adds an index entry mapping fieldValue to entityKey. If the index
// enforces uniqueness and a different entity already maps to the same
// field value, an index.UniqueViolationError is returned. The entry is stored
// with an empty value; the composite key encodes all information.
// For numeric indexes, fieldValue is encoded as an order-preserving numeric
// term (index.EncodeNumericValue). Non-numeric values and NaN are silently
// skipped.
func (p *Index) Put(entityKey []byte, fieldValue []byte) error {
	if p.closed.Load() {
		return &index.ClosedError{Name: p.name}
	}
	c, done, err := p.enter()
	if err != nil {
		return err
	}
	defer done()
	return p.put(c, entityKey, fieldValue)
}

// put is Put inside the admitted call c.
func (p *Index) put(c call, entityKey []byte, fieldValue []byte) error {
	if p.closed.Load() {
		return &index.ClosedError{Name: p.name}
	}
	if err := c.readable(); err != nil {
		return err
	}
	if fieldValue == nil {
		return &index.NilFieldValueError{Op: "put"}
	}

	encoded, ok := p.encodeValue(fieldValue)
	if !ok {
		return nil // non-numeric value; skip silently
	}

	if p.unique {
		existing, err := p.getEntityKeys(c, encoded)
		if err != nil {
			return err
		}
		if len(existing) > 0 && bytes.Equal(existing[0], entityKey) {
			// Same entity key already indexed; idempotent put.
			return nil
		}
		if len(existing) > 0 {
			return &index.UniqueViolationError{
				IndexName:   p.name,
				FieldValue:  fieldValue,
				ExistingKey: existing[0],
				NewKey:      entityKey,
			}
		}
	}

	return p.set(c, p.buildKey(encoded, entityKey))
}

// Get retrieves all entity keys associated with the given field value.
// Returns an empty slice if no entities are found. For numeric indexes,
// fieldValue is encoded before the lookup.
func (p *Index) Get(fieldValue []byte) ([][]byte, error) {
	if p.closed.Load() {
		return nil, &index.ClosedError{Name: p.name}
	}
	c, done, err := p.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return p.get(c, fieldValue)
}

// get is Get inside the admitted call c.
func (p *Index) get(c call, fieldValue []byte) ([][]byte, error) {
	if p.closed.Load() {
		return nil, &index.ClosedError{Name: p.name}
	}
	if err := c.readable(); err != nil {
		return nil, err
	}
	if fieldValue == nil {
		return nil, &index.NilFieldValueError{Op: "get"}
	}

	encoded, ok := p.encodeValue(fieldValue)
	if !ok {
		return [][]byte{}, nil // non-numeric value; nothing to find
	}

	keys, err := p.getEntityKeys(c, encoded)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return [][]byte{}, nil
	}
	return keys, nil
}

// Delete removes the index entry for the given entity key and field value.
// For numeric indexes, fieldValue is encoded before building the delete key.
func (p *Index) Delete(entityKey []byte, fieldValue []byte) error {
	if p.closed.Load() {
		return &index.ClosedError{Name: p.name}
	}
	c, done, err := p.enter()
	if err != nil {
		return err
	}
	defer done()
	return p.delete(c, entityKey, fieldValue)
}

// delete is Delete inside the admitted call c.
func (p *Index) delete(c call, entityKey []byte, fieldValue []byte) error {
	if p.closed.Load() {
		return &index.ClosedError{Name: p.name}
	}
	if err := c.readable(); err != nil {
		return err
	}
	if fieldValue == nil {
		return &index.NilFieldValueError{Op: "delete"}
	}

	encoded, ok := p.encodeValue(fieldValue)
	if !ok {
		return nil // non-numeric value; nothing to delete
	}

	return p.del(c, p.buildKey(encoded, entityKey))
}

// Scan retrieves all index entries with field values in the half-open
// interval [start, end). Returns a map of field value strings to entity
// key slices. For numeric indexes, start and end are encoded before use
// so that the byte-range comparison is numerically correct; the result
// map keys are decoded back to decimal strings. A nil start or end means
// unbounded on that side (matching the [start, end) semantics used by
// pkg/sql/provider/range_translator.go for open-ended range predicates
// such as "> x" or "< x"). Returns an index.InvalidNumericBoundError if a
// non-nil bound cannot be parsed as a number on a numeric index.
func (p *Index) Scan(start, end []byte) (map[string][][]byte, error) {
	if p.closed.Load() {
		return nil, &index.ClosedError{Name: p.name}
	}
	c, done, err := p.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return p.scan(c, start, end)
}

// scan is Scan inside the admitted call c: it
// re-runs c's read check every gateStride keys and once before it returns, and a
// refusal returns no keys.
func (p *Index) scan(c call, start, end []byte) (map[string][][]byte, error) {
	if p.closed.Load() {
		return nil, &index.ClosedError{Name: p.name}
	}
	if err := c.readable(); err != nil {
		return nil, err
	}

	var lower, upper []byte
	if start != nil {
		encodedStart, err := p.resolveScanBound(start, "scan start")
		if err != nil {
			return nil, err
		}
		lower = p.buildScanBound(encodedStart)
	} else {
		lower = p.buildIndexPrefix()
	}

	if end != nil {
		encodedEnd, err := p.resolveScanBound(end, "scan end")
		if err != nil {
			return nil, err
		}
		upper = p.buildScanBound(encodedEnd)
	} else {
		upper = indexkey.Successor(p.buildIndexPrefix())
	}

	iter, err := p.newIter(c, &pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	result := make(map[string][][]byte)
	n := 0
	for iter.First(); iter.Valid(); iter.Next() {
		if n++; n%gateStride == 0 {
			if err := c.readable(); err != nil {
				return nil, err
			}
		}
		fv, ek, parseErr := p.parseKey(iter.Key())
		if parseErr != nil {
			return nil, parseErr
		}
		key := p.decodeValue(fv)
		result[key] = append(result[key], ek)
	}
	if err := iter.Error(); err != nil {
		return nil, c.iterErr(err)
	}
	if err := c.readable(); err != nil {
		return nil, err
	}

	return result, nil
}

// GetAll retrieves all entity keys in the index, deduplicated and sorted
// for deterministic output.
func (p *Index) GetAll() ([][]byte, error) {
	if p.closed.Load() {
		return nil, &index.ClosedError{Name: p.name}
	}
	c, done, err := p.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return p.getAll(c)
}

// getAll is GetAll inside the admitted call c, whose read check it re-runs
// as scan does.
func (p *Index) getAll(c call) ([][]byte, error) {
	if p.closed.Load() {
		return nil, &index.ClosedError{Name: p.name}
	}
	if err := c.readable(); err != nil {
		return nil, err
	}

	prefix := p.buildIndexPrefix()
	upper := indexkey.Successor(prefix)

	iter, err := p.newIter(c, &pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	seen := make(map[string]struct{})
	var keys [][]byte
	n := 0
	for iter.First(); iter.Valid(); iter.Next() {
		if n++; n%gateStride == 0 {
			if err := c.readable(); err != nil {
				return nil, err
			}
		}
		ek, extractErr := extractEntityKey(iter.Key())
		if extractErr != nil {
			return nil, extractErr
		}
		s := string(ek)
		if _, exists := seen[s]; !exists {
			seen[s] = struct{}{}
			keyCopy := make([]byte, len(ek))
			copy(keyCopy, ek)
			keys = append(keys, keyCopy)
		}
	}
	if err := iter.Error(); err != nil {
		return nil, c.iterErr(err)
	}

	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i], keys[j]) < 0
	})

	if getAllSortedHook != nil {
		getAllSortedHook()
	}
	// The final check runs after the sort, immediately before the keys are
	// returned: a seal landing while they are sorted refuses them too.
	if err := c.readable(); err != nil {
		return nil, err
	}
	return keys, nil
}

// Clear removes all entries from the index using a batch deletion over
// the entire index prefix range.
func (p *Index) Clear() error {
	if p.closed.Load() {
		return &index.ClosedError{Name: p.name}
	}
	c, done, err := p.enter()
	if err != nil {
		return err
	}
	defer done()
	return p.clear(c)
}

// clear is Clear inside the admitted call c: it collects the index's keys
// first and runs c's write check immediately before it commits their
// deletes (or stages them into c's batch), so a refused clear removes
// nothing.
func (p *Index) clear(c call) error {
	if p.closed.Load() {
		return &index.ClosedError{Name: p.name}
	}
	if err := c.readable(); err != nil {
		return err
	}

	prefix := p.buildIndexPrefix()
	upper := indexkey.Successor(prefix)

	iter, err := p.newIter(c, &pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	if err != nil {
		return err
	}
	var keys [][]byte
	for iter.First(); iter.Valid(); iter.Next() {
		k := make([]byte, len(iter.Key()))
		copy(k, iter.Key())
		keys = append(keys, k)
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close()
		return c.iterErr(err)
	}
	if err := iter.Close(); err != nil {
		return c.iterErr(err)
	}
	if err := c.readable(); err != nil {
		return err
	}

	if c.batch != nil {
		if err := c.writable(); err != nil {
			return err
		}
		for _, k := range keys {
			if err := c.batch.Delete(k, nil); err != nil {
				return err
			}
		}
		return nil
	}

	batch := p.db.NewBatch()
	defer func() { _ = batch.Close() }()
	for _, k := range keys {
		if err := batch.Delete(k, nil); err != nil {
			return err
		}
	}
	if err := c.writable(); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// Close marks the index as closed. Subsequent operations return a
// index.ClosedError. Index does not own the PebbleDB instance, so
// the database is not closed.
func (p *Index) Close() error {
	p.closed.Store(true)
	return nil
}

// getEntityKeys scans all entity keys for a specific field value using
// a prefix iterator.
func (p *Index) getEntityKeys(c call, fieldValue []byte) ([][]byte, error) {
	prefix := p.buildValuePrefix(fieldValue)
	upper := indexkey.Successor(prefix)

	iter, err := p.newIter(c, &pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upper,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	var keys [][]byte
	n := 0
	for iter.First(); iter.Valid(); iter.Next() {
		if n++; n%gateStride == 0 {
			if err := c.readable(); err != nil {
				return nil, err
			}
		}
		ek, extractErr := extractEntityKey(iter.Key())
		if extractErr != nil {
			return nil, extractErr
		}
		keyCopy := make([]byte, len(ek))
		copy(keyCopy, ek)
		keys = append(keys, keyCopy)
	}
	if err := iter.Error(); err != nil {
		return nil, c.iterErr(err)
	}
	if err := c.readable(); err != nil {
		return nil, err
	}

	return keys, nil
}

// buildKey constructs the full composite index key:
// "idx:" + name + ":" + fieldValue + ":" + entityKey + uint32BE(len(entityKey)).
func (p *Index) buildKey(fieldValue []byte, entityKey []byte) []byte {
	prefix := p.buildValuePrefix(fieldValue)
	key := make([]byte, len(prefix)+len(entityKey)+entityKeyLenSize)
	n := copy(key, prefix)
	n += copy(key[n:], entityKey)
	binary.BigEndian.PutUint32(key[n:], uint32(len(entityKey)))
	return key
}

// buildValuePrefix constructs the prefix for a specific field value:
// "idx:" + name + ":" + fieldValue + ":".
func (p *Index) buildValuePrefix(fieldValue []byte) []byte {
	indexPrefix := p.buildIndexPrefix()
	prefix := make([]byte, len(indexPrefix)+len(fieldValue)+len(indexkey.Separator))
	n := copy(prefix, indexPrefix)
	n += copy(prefix[n:], fieldValue)
	copy(prefix[n:], indexkey.Separator)
	return prefix
}

// buildScanBound constructs a range bound for scan operations without
// a trailing ':' separator. The ':' separator (0x3A) sorts after digits
// (0x30-0x39), which breaks lexicographic range scans when values share
// common prefixes of different lengths.
// Format: "idx:" + name + ":" + fieldValue.
func (p *Index) buildScanBound(fieldValue []byte) []byte {
	indexPrefix := p.buildIndexPrefix()
	bound := make([]byte, len(indexPrefix)+len(fieldValue))
	n := copy(bound, indexPrefix)
	copy(bound[n:], fieldValue)
	return bound
}

// buildIndexPrefix constructs the prefix for the entire index: for
// generation 0, "idx:" + name + ":"; for a generation g >= 1,
// indexkey.GenerationIndexPrefix(name, g). Every read, write, clear, GetAll
// and Scan builds its keys from it, so each resolves to the index's own
// generation.
func (p *Index) buildIndexPrefix() []byte {
	if p.generation != 0 {
		return indexkey.GenerationIndexPrefix(p.name, p.generation)
	}
	prefix := make([]byte, len(indexkey.Prefix)+len(p.name)+len(indexkey.Separator))
	n := copy(prefix, indexkey.Prefix)
	n += copy(prefix[n:], p.name)
	copy(prefix[n:], indexkey.Separator)
	return prefix
}

// extractEntityKey extracts the variable-length entity key from the end
// of a composite index key. The last 4 bytes encode the entity key length
// as a uint32 big-endian value. The entity key occupies the preceding
// keyLen bytes.
func extractEntityKey(key []byte) ([]byte, error) {
	if len(key) < entityKeyLenSize {
		return nil, &index.KeyTooShortError{}
	}
	keyLen := binary.BigEndian.Uint32(key[len(key)-entityKeyLenSize:])
	if uint32(len(key)) < keyLen+entityKeyLenSize {
		return nil, &index.KeyTooShortError{}
	}
	start := len(key) - entityKeyLenSize - int(keyLen)
	return key[start : start+int(keyLen)], nil
}

// parseKey parses a full composite index key into its field value and
// entity key components. The key must begin with the index prefix. After
// the prefix, the remaining bytes are:
//
//	fieldValue + ":" + entityKey + uint32BE(len(entityKey))
//
// The parser reads the trailing length suffix backward to locate the
// entity key, then expects a ":" separator before it. Everything before
// the separator is the field value.
func (p *Index) parseKey(key []byte) (fieldValue []byte, entityKey []byte, err error) {
	prefix := p.buildIndexPrefix()
	if len(key) < len(prefix) {
		return nil, nil, &index.KeyPrefixMismatchError{}
	}

	for i := range prefix {
		if key[i] != prefix[i] {
			return nil, nil, &index.KeyPrefixMismatchError{}
		}
	}

	// After the index prefix, the remaining bytes are:
	// fieldValue + ":" + entityKey + uint32BE(len(entityKey))
	rest := key[len(prefix):]
	// Minimum: 1 byte separator + 0 byte entityKey + 4 bytes length = 5
	if len(rest) < len(indexkey.Separator)+entityKeyLenSize {
		return nil, nil, &index.KeyTooShortError{}
	}

	// Read the trailing 4-byte length suffix.
	keyLen := binary.BigEndian.Uint32(rest[len(rest)-entityKeyLenSize:])

	// Validate there are enough bytes for separator + entityKey + length suffix.
	if uint32(len(rest)) < uint32(len(indexkey.Separator))+keyLen+entityKeyLenSize {
		return nil, nil, &index.KeyTooShortError{}
	}

	// Extract the entity key (keyLen bytes before the length suffix).
	ekStart := len(rest) - entityKeyLenSize - int(keyLen)
	entityKey = make([]byte, keyLen)
	copy(entityKey, rest[ekStart:ekStart+int(keyLen)])

	// The byte immediately before the entity key must be the separator ":".
	sepIdx := ekStart - len(indexkey.Separator)
	if sepIdx < 0 {
		return nil, nil, &index.KeyTooShortError{}
	}

	// Extract the field value (everything before the separator).
	fieldValue = make([]byte, sepIdx)
	copy(fieldValue, rest[:sepIdx])

	return fieldValue, entityKey, nil
}

// Compile-time assertion.
var _ index.Index = (*Index)(nil)

// Admitted returns a view of p for calls made inside an operation the
// caller has already admitted through p's gate, such as a store's update
// or lookup holding its own admission, pass. While p's gate confirms pass
// is a live admission of its own (Gate.Issued), the view's calls enter no
// admission of their own, which a gate closing while the operation drains
// would refuse, and run pass's checks where p's methods run their own
// pass's. A nil pass, one the gate did not issue, and one whose Done has
// run give the view no such standing: each of its calls enters p's gate
// as a direct call does. An index without a gate runs the view's calls
// under pass's checks, or none for a nil pass.
//
// batch, when not nil, is the caller's indexed batch: the view reads
// through it and stages its writes into it, so they commit, or are
// dropped, with the caller's own writes. A nil batch reads and writes p's
// database directly. p itself, and its gate, are unchanged.
func (p *Index) Admitted(pass Pass, batch *pebble.Batch) index.Index {
	return &admittedIndex{p: p, pass: pass, batch: batch}
}

// admittedIndex is the view Admitted returns.
type admittedIndex struct {
	p     *Index
	pass  Pass
	batch *pebble.Batch
}

// enter admits one call of the view: under the view's pass while p's gate
// confirms it, through p's gate otherwise. The closed check precedes both.
// ErrForeignBatch is the error every call of an Admitted view returns when
// its batch is not over the view's database: staging into it would write
// another database's batch, and reading through it would read another
// database. The view touches nothing.
var ErrForeignBatch = errors.New("pebbleindex: batch belongs to another database")

// ownsBatch reports whether b is a batch over p.db. Pebble keeps a batch's
// database unexported, so it is read by reflection, as the storage layer's
// Stage does.
func (p *Index) ownsBatch(b *pebble.Batch) bool {
	if b == nil || p.db == nil {
		return false
	}
	f := reflect.ValueOf(b).Elem().FieldByName("db")
	if !f.IsValid() || f.Kind() != reflect.Pointer || f.IsNil() {
		return false
	}
	return f.Pointer() == reflect.ValueOf(p.db).Pointer()
}

// enter admits one read of the view: under the view's pass while p's gate
// confirms it, through p's gate otherwise. The closed check and the batch
// ownership check precede both.
func (a *admittedIndex) enter() (call, func(), error) {
	if a.p.closed.Load() {
		return call{}, nil, &index.ClosedError{Name: a.p.name}
	}
	if a.batch != nil && !a.p.ownsBatch(a.batch) {
		return call{}, nil, ErrForeignBatch
	}
	if a.pass != nil && (a.p.gate == nil || a.p.gate.Issued(a.pass)) {
		return call{readable: a.pass.Readable, writable: a.pass.Writable, batch: a.batch}, func() {}, nil
	}
	c, done, err := a.p.enter()
	if err != nil {
		return call{}, nil, err
	}
	c.batch = a.batch
	return c, done, nil
}

// enterWrite admits one mutation of the view. A batched mutation stages
// into the caller's batch, which commits under the caller's admission, so
// it runs as enter admits it. An unbatched mutation is durable on its own:
// it never rides the view's pass, which may outlive a gate that has since
// shut, and takes a fresh admission through p's gate instead. An index
// without a gate has no admission of its own to take, so its unbatched
// mutation runs under the view's pass: one whose Writable refuses refuses
// the mutation before it writes, as it refuses the view's reads.
func (a *admittedIndex) enterWrite() (call, func(), error) {
	if a.batch != nil {
		return a.enter()
	}
	if a.p.closed.Load() {
		return call{}, nil, &index.ClosedError{Name: a.p.name}
	}
	if a.p.gate == nil && a.pass != nil {
		return call{readable: a.pass.Readable, writable: a.pass.Writable}, func() {}, nil
	}
	return a.p.enter()
}

func (a *admittedIndex) Name() string   { return a.p.Name() }
func (a *admittedIndex) IsUnique() bool { return a.p.IsUnique() }
func (a *admittedIndex) Close() error   { return a.p.Close() }

func (a *admittedIndex) Clear() error {
	c, done, err := a.enterWrite()
	if err != nil {
		return err
	}
	defer done()
	return a.p.clear(c)
}

func (a *admittedIndex) Put(entityKey []byte, fieldValue []byte) error {
	c, done, err := a.enterWrite()
	if err != nil {
		return err
	}
	defer done()
	return a.p.put(c, entityKey, fieldValue)
}

func (a *admittedIndex) Get(fieldValue []byte) ([][]byte, error) {
	c, done, err := a.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return a.p.get(c, fieldValue)
}

func (a *admittedIndex) Delete(entityKey []byte, fieldValue []byte) error {
	c, done, err := a.enterWrite()
	if err != nil {
		return err
	}
	defer done()
	return a.p.delete(c, entityKey, fieldValue)
}

func (a *admittedIndex) Scan(start, end []byte) (map[string][][]byte, error) {
	c, done, err := a.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return a.p.scan(c, start, end)
}

func (a *admittedIndex) GetAll() ([][]byte, error) {
	c, done, err := a.enter()
	if err != nil {
		return nil, err
	}
	defer done()
	return a.p.getAll(c)
}
