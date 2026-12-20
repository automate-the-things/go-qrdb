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

package vlog

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/transparency-dev/merkle/compact"
	"github.com/transparency-dev/merkle/rfc6962"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// HashSHA256 is the one tree hash a log may name: RFC 9162 / RFC 6962 tree
// hashing over SHA-256, with the 0x00 leaf and 0x01 node prefixes.
const HashSHA256 = "sha256"

// MaxAppendPerCommand caps how many entries one append stages, as
// MaxPrunePerCommand caps a prune and an ExpireBodies call.
const MaxAppendPerCommand = 10000

// hasher is the tree hasher every log uses; factory builds compact ranges
// over it. Both are the merkle library's: go-qrdb hashes nothing itself.
var (
	hasher  = rfc6962.DefaultHasher
	factory = &compact.RangeFactory{Hash: hasher.HashChildren}
)

// LogID names one log: the tenant that owns it, the database it lives in and
// its name within that database.
type LogID struct {
	TenantID string
	Database string
	Log      string
}

// Validate refuses a name that would not address exactly one log: any of the
// three containing '/', which ValidateTenantID refuses for the audit table's
// tenant segment for the same reason, or an empty database or log name.
func (id LogID) Validate() error {
	if strings.Contains(id.TenantID, "/") {
		return &InvalidLogNameError{Field: "tenant", Name: id.TenantID}
	}
	if id.Database == "" || strings.Contains(id.Database, "/") {
		return &InvalidLogNameError{Field: "database", Name: id.Database}
	}
	if id.Log == "" || strings.Contains(id.Log, "/") {
		return &InvalidLogNameError{Field: "log", Name: id.Log}
	}
	return nil
}

// String returns id as tenant/database/log.
func (id LogID) String() string {
	return id.TenantID + "/" + id.Database + "/" + id.Log
}

// Descriptor is what a log's owner sets at create, stored as the log's "d"
// record.
type Descriptor struct {
	// Origin is the log's identity, the first line of every checkpoint for
	// it: non-empty, valid UTF-8, no control characters.
	Origin string `json:"origin"`

	// Hash is the tree hash; HashSHA256 is the only one.
	Hash string `json:"hash"`

	// VerifierKeys are the keys a checkpoint's signature is checked against,
	// opaque to go-qrdb.
	VerifierKeys []string `json:"verifier_keys,omitempty"`

	// AllowExpireBodies permits ExpireBodies on the log.
	AllowExpireBodies bool `json:"allow_expire_bodies,omitempty"`

	// Keys are the versions of the key that signs the log's heads, in
	// version order from FirstKeyVersion; the last is current, and a head
	// verifies against the key its KeyVersion names. Create records the
	// first, RotateKey appends the next. A log without keys is not signed
	// by the service.
	Keys []HeadKey `json:"keys,omitempty"`

	// TreeStart is S₀, the audit sequence number of the audit instance's
	// leaf 0: the first audit event appended after featuregate.VerifiableLog
	// is enabled for its group (docs/databases/architecture.md §7). Leaf i
	// is the audit event at sequence TreeStart+i. Zero, and absent, on
	// every other log.
	TreeStart uint64 `json:"tree_start,omitempty"`

	// Audit marks the audit instance: only AuditDescriptor sets it. A log
	// is the instance when IsAuditLog names it and its descriptor has
	// Audit; a log created under the audit name before the instance
	// existed has no Audit, keeps its own entries, and is never
	// reinterpreted (docs/databases/architecture.md §7).
	Audit bool `json:"audit,omitempty"`

	// Incarnation is the incarnation of the database the log was created in
	// (database.Database.Incarnation), set by the log service, never by the
	// caller. DropDatabase deletes only logs of the incarnation it names, so
	// a stale drop leaves the logs of a database created again under the
	// name alone. Empty where the database recorded none.
	Incarnation string `json:"incarnation,omitempty"`

	// Cosigners are the C2SP Ed25519 checkpoint cosigners
	// (docs/reference/c2sp-tlog-cosignature.md) whose cosignatures count
	// towards CosignThreshold, each a distinct cosigner name with its key.
	// Absent on a log with no cosigners, so every descriptor stored before
	// the field existed reads unchanged.
	Cosigners []CosignerKey `json:"cosigners,omitempty"`

	// CosignThreshold is how many of Cosigners must cosign a checkpoint for
	// Cosigned to report it co-signed: at least one and at most
	// len(Cosigners) when there are cosigners, zero when there are none. It
	// is at most 15: a checkpoint carries at most 16 signature lines and the
	// log's own signature takes one.
	CosignThreshold int `json:"cosign_threshold,omitempty"`
}

// Key returns the log's key at version.
func (d Descriptor) Key(version uint32) (HeadKey, bool) {
	if version == 0 || uint64(version) > uint64(len(d.Keys)) {
		return HeadKey{}, false
	}
	return d.Keys[version-1], true
}

// CurrentKey returns the key that signs the log's new heads.
func (d Descriptor) CurrentKey() (HeadKey, bool) {
	return d.Key(uint32(len(d.Keys)))
}

// validate refuses a descriptor Create cannot store.
func (d Descriptor) validate() error {
	if d.Origin == "" || !utf8.ValidString(d.Origin) || strings.ContainsFunc(d.Origin, unicode.IsControl) {
		return &InvalidDescriptorError{Reason: "origin must be non-empty UTF-8 without control characters"}
	}
	if d.Hash != HashSHA256 {
		return &InvalidDescriptorError{Reason: "unsupported hash " + d.Hash}
	}
	for i, k := range d.Keys {
		if k.Version != FirstKeyVersion+uint32(i) {
			return &InvalidDescriptorError{Reason: "key " + strconv.Itoa(i) + " has version " + KeyRef(k.Version)}
		}
		if err := k.validate(); err != nil {
			return &InvalidDescriptorError{Reason: err.Error()}
		}
	}
	return d.validateCosigners()
}

// logState is the in-memory half of one log's head record: size is the
// number of entries, lo the lowest index whose body has not expired, hashes
// the compact range of [0, size), and allowExpire the descriptor's flag.
type logState struct {
	size        uint64
	lo          uint64
	hashes      [][]byte
	allowExpire bool
	// treeStart is the descriptor's TreeStart: the audit sequence of leaf 0
	// on an audit instance, zero on every other log.
	treeStart uint64
	// audit is the descriptor's Audit: the log is its tenant's audit
	// instance.
	audit bool
}

// getFunc reads one record, answering nil, nil for an absent key as
// storage.Reader.Get does.
type getFunc func(key []byte) ([]byte, error)

// restoreLogs reads every named log's descriptor and head from r. It visits
// each log once, seeking past the log's entries and nodes rather than
// scanning them, so its cost is in the number of logs, not their size.
func restoreLogs(r storage.Reader) (map[LogID]logState, error) {
	logs := make(map[LogID]logState)
	it := r.NewIterator(&storage.IteratorOptions{
		LowerBound: []byte(LogTablePrefix),
		UpperBound: prefixEnd([]byte(LogTablePrefix)),
	})
	for ok := it.SeekToFirst(); ok && it.Valid(); {
		// Cloned for the same reason Restore captures its key: the slice
		// Key() returns is not the caller's past the next iterator call.
		key := bytes.Clone(it.Key())
		// A seal landing between Valid and the copy leaves Key nil with
		// the seal on Error: that is a read failure, not a corrupt table.
		if err := it.Error(); err != nil {
			_ = it.Close()
			return nil, &TableReadError{Err: err}
		}
		id, prefix, parsed := parseLogPrefix(key)
		if !parsed {
			_ = it.Close()
			return nil, &CorruptTableError{Key: string(key), Reason: "key outside any log's prefix"}
		}
		st, err := readLogState(r.Get, id)
		if err != nil {
			_ = it.Close()
			return nil, err
		}
		logs[id] = st
		ok = it.Seek(prefixEnd(prefix))
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return nil, &TableReadError{Err: err}
	}
	if err := it.Close(); err != nil {
		return nil, &TableReadError{Err: err}
	}
	return logs, nil
}

// readLogState reads id's descriptor and head records. Create stages both,
// so a log with either missing is corrupt.
func readLogState(get getFunc, id LogID) (logState, error) {
	dk := descriptorKey(id)
	raw, err := get(dk)
	if err != nil {
		return logState{}, &TableReadError{Err: err}
	}
	var desc Descriptor
	if raw == nil || json.Unmarshal(raw, &desc) != nil {
		return logState{}, &CorruptTableError{Key: string(dk), Reason: "missing or malformed descriptor"}
	}
	size, lo, hashes, err := readLogHead(get, id)
	if missing := (*LogNotFoundError)(nil); errors.As(err, &missing) {
		return logState{}, &CorruptTableError{Key: string(logHeadKey(id)), Reason: "descriptor without a head"}
	}
	if err != nil {
		return logState{}, err
	}
	return logState{size: size, lo: lo, hashes: hashes, allowExpire: desc.AllowExpireBodies, treeStart: desc.TreeStart, audit: desc.Audit}, nil
}

// readLogHead reads and decodes id's head record, answering
// *LogNotFoundError when there is none.
func readLogHead(get getFunc, id LogID) (size, lo uint64, hashes [][]byte, err error) {
	hk := logHeadKey(id)
	raw, err := get(hk)
	if err != nil {
		return 0, 0, nil, &TableReadError{Err: err}
	}
	if raw == nil {
		return 0, 0, nil, &LogNotFoundError{ID: id}
	}
	size, lo, hashes, ok := decodeLogHead(raw)
	if !ok {
		return 0, 0, nil, &CorruptTableError{Key: string(hk), Reason: "malformed head record"}
	}
	return size, lo, hashes, nil
}

// readHash reads the tree node at key, which must be stored: every perfect
// subtree a proof or a root names was completed by an earlier append.
func readHash(get getFunc, key []byte) ([]byte, error) {
	v, err := get(key)
	if err != nil {
		return nil, &TableReadError{Err: err}
	}
	if len(v) != hashSize {
		return nil, &CorruptTableError{Key: string(key), Reason: "missing or malformed tree node"}
	}
	return v, nil
}

// readNodes reads the hashes of the tree nodes ids names, in order.
func readNodes(get getFunc, id LogID, ids []compact.NodeID) ([][]byte, error) {
	hashes := make([][]byte, len(ids))
	for i, nid := range ids {
		h, err := readHash(get, nodeKey(id, nid.Level, nid.Index))
		if err != nil {
			return nil, err
		}
		hashes[i] = h
	}
	return hashes, nil
}

// rangeRoot returns the root of id's tree of size whose compact range is
// hashes. The range is the head's own or one read node by node from the IDs
// compact.RangeNodes names, so it always has the shape size requires.
func rangeRoot(id LogID, size uint64, hashes [][]byte) ([]byte, error) {
	if size == 0 {
		return hasher.EmptyRoot(), nil
	}
	rng, err := factory.NewRange(0, size, hashes)
	if err != nil {
		return nil, &CorruptTableError{Key: string(logHeadKey(id)), Reason: err.Error()}
	}
	root, err := rng.GetRootHash(nil)
	if err != nil {
		return nil, &CorruptTableError{Key: string(logHeadKey(id)), Reason: err.Error()}
	}
	return root, nil
}

// rootAt returns the root of id's tree at size, from the stored perfect
// subtrees covering [0, size).
func rootAt(get getFunc, id LogID, size uint64) ([]byte, error) {
	hashes, err := readNodes(get, id, compact.RangeNodes(0, size, nil))
	if err != nil {
		return nil, err
	}
	return rangeRoot(id, size, hashes)
}

// BeginUpdate drops the tree nodes and checkpoints staged by the previous
// Update call. A state machine calls it at the start of every Update call,
// once that call's predecessor has committed, so apply reads through exactly
// the records the current call has staged and not yet committed.
func (c *Chain) BeginUpdate() {
	c.mu.Lock()
	clear(c.staged)
	c.mu.Unlock()
}

// stagedGet returns a getFunc that reads the current call's staged records
// before r.
func (c *Chain) stagedGet(r storage.Reader) getFunc {
	return func(key []byte) ([]byte, error) {
		if v, ok := c.staged[string(key)]; ok {
			return v, nil
		}
		return r.Get(key)
	}
}

// stagingWriter is the Writer the named-log commands stage through: every
// Set and Delete reaching w is mirrored into c.staged (a deletion as a nil
// value), so a later command of the same Update reads and enumerates the
// batch as it will commit, whatever r sees. The caller holds c.mu.
type stagingWriter struct {
	c *Chain
	w Writer
}

func (s stagingWriter) Set(key, value []byte) error {
	if err := s.w.Set(key, value); err != nil {
		return err
	}
	if value == nil {
		value = []byte{}
	}
	s.c.staged[string(key)] = value
	return nil
}

func (s stagingWriter) Delete(key []byte) error {
	if err := s.w.Delete(key); err != nil {
		return err
	}
	s.c.staged[string(key)] = nil
	return nil
}

// staging wraps w so its writes are recorded in c.staged; a Writer already
// wrapped is returned as is. The caller holds c.mu.
func (c *Chain) staging(w Writer) Writer {
	if s, ok := w.(stagingWriter); ok && s.c == c {
		return w
	}
	return stagingWriter{c: c, w: w}
}

// batchCursor walks the keys under one prefix as the current Update will
// leave them: the committed iterator's keys merged, in order, with the keys
// staged under the prefix, less every key the Update deleted.
type batchCursor struct {
	it     storage.Iterator
	itOK   bool
	staged map[string][]byte
	keys   []string // staged keys under the prefix, sorted
	si     int
	key    []byte
	fromIt bool
	fromS  bool
}

func newBatchCursor(it storage.Iterator, staged map[string][]byte, prefix []byte) *batchCursor {
	b := &batchCursor{it: it, staged: staged}
	for k := range staged {
		if strings.HasPrefix(k, string(prefix)) {
			b.keys = append(b.keys, k)
		}
	}
	slices.Sort(b.keys)
	return b
}

func (b *batchCursor) first() bool {
	b.itOK, b.si = b.it.SeekToFirst(), 0
	return b.settle()
}

func (b *batchCursor) next() bool {
	b.advance()
	return b.settle()
}

func (b *batchCursor) seek(target []byte) bool {
	b.itOK = b.it.Seek(target)
	for b.si < len(b.keys) && b.keys[b.si] < string(target) {
		b.si++
	}
	return b.settle()
}

func (b *batchCursor) advance() {
	if b.fromIt {
		b.itOK = b.it.Next()
	}
	if b.fromS {
		b.si++
	}
}

func (b *batchCursor) settle() bool {
	for {
		b.itOK = b.itOK && b.it.Valid()
		hasS := b.si < len(b.keys)
		if !b.itOK && !hasS {
			return false
		}
		b.fromIt, b.fromS = b.itOK, hasS
		if b.itOK && hasS {
			switch cmp := bytes.Compare(b.it.Key(), []byte(b.keys[b.si])); {
			case cmp < 0:
				b.fromS = false
			case cmp > 0:
				b.fromIt = false
			}
		}
		if b.fromIt {
			b.key = bytes.Clone(b.it.Key())
		} else {
			b.key = []byte(b.keys[b.si])
		}
		if v, ok := b.staged[string(b.key)]; ok && v == nil {
			b.advance()
			continue
		}
		return true
	}
}

// Create stages a new log's descriptor and empty head into w. It refuses an
// invalid name or descriptor, a descriptor recording more than the first key,
// and a log that already exists. A key the descriptor records is held by its
// provider outside go-qrdb; CreateWithKey stores the software provider's.
func (c *Chain) Create(w Writer, id LogID, desc Descriptor) error {
	return c.create(w, id, desc, nil)
}

// CreateWithKey stages a new log as Create does, and its head-signing key as
// the k/<version> record beside the descriptor, in the same writes: the key
// and the log exist together or not at all. The descriptor must record
// exactly that key, which must be Ed25519 or ECDSA P-256.
func (c *Chain) CreateWithKey(w Writer, id LogID, desc Descriptor, key SigningKey) error {
	if len(desc.Keys) != 1 {
		return &InvalidDescriptorError{Reason: "a log created with its key records exactly that key, not " + strconv.Itoa(len(desc.Keys))}
	}
	if err := desc.Keys[0].matches(key); err != nil {
		return err
	}
	return c.create(w, id, desc, &key)
}

// CreateWithSealedKey stages a new log as CreateWithKey does, with a key
// record whose PKCS8 the proposer sealed under a database barrier after it
// matched the key against the descriptor (a barrier database's logs, owner
// ruling 1234). The sealed record cannot be decoded here, so only its
// version is checked against the descriptor's one key.
func (c *Chain) CreateWithSealedKey(w Writer, id LogID, desc Descriptor, key SigningKey) error {
	if len(desc.Keys) != 1 {
		return &InvalidDescriptorError{Reason: "a log created with its key records exactly that key, not " + strconv.Itoa(len(desc.Keys))}
	}
	if err := desc.Keys[0].sealedMatches(key); err != nil {
		return err
	}
	return c.create(w, id, desc, &key)
}

// sealedMatches refuses a sealed k/<version> record that cannot be this
// key's: an empty record or one at another version. The record's key is
// sealed, so it is not compared.
func (k HeadKey) sealedMatches(record SigningKey) error {
	if len(record.PKCS8) == 0 {
		return &InvalidSigningKeyError{Reason: "empty sealed key record"}
	}
	if record.Version != k.Version {
		return &InvalidSigningKeyError{Reason: "key record version " + KeyRef(record.Version) + " for key version " + KeyRef(k.Version)}
	}
	return nil
}

// create stages the descriptor, the empty head and, when key is not nil, the
// signing key.
func (c *Chain) create(w Writer, id LogID, desc Descriptor, key *SigningKey) error {
	if err := id.Validate(); err != nil {
		return err
	}
	if err := desc.validate(); err != nil {
		return err
	}
	if len(desc.Keys) > 1 {
		return &InvalidDescriptorError{Reason: "a log is created with at most its first key"}
	}
	if desc.TreeStart != 0 {
		return &InvalidDescriptorError{Reason: "tree_start is recorded only by the audit instance's first event"}
	}
	// A struct of strings, slices, integers and a bool always marshals, and
	// always to the same bytes.
	body, _ := json.Marshal(desc)

	c.mu.Lock()
	defer c.mu.Unlock()
	w = c.staging(w)

	if c.auditInstanceLocked(id) {
		return &ReservedLogError{ID: id}
	}
	if _, ok := c.logs[id]; ok {
		return &LogExistsError{ID: id}
	}
	if err := w.Set(descriptorKey(id), body); err != nil {
		return &TableWriteError{Err: err}
	}
	if err := w.Set(logHeadKey(id), encodeLogHead(0, 0, nil)); err != nil {
		return &TableWriteError{Err: err}
	}
	if key != nil {
		if err := w.Set(keyKey(id, key.Version), key.PKCS8); err != nil {
			return &TableWriteError{Err: err}
		}
	}
	c.staged[string(descriptorKey(id))] = body
	c.logs[id] = logState{allowExpire: desc.AllowExpireBodies}
	return nil
}

// RotateKey stages next as id's current head-signing key: the descriptor
// with next appended and, when record is not nil, the software provider's
// k/<version> record, in the same writes. next must be the version after the
// log's current key, so of two rotations racing from the same key the second
// to apply is refused with *KeyVersionConflictError. Earlier keys stay in the
// descriptor, and their records in the table, so every head already signed
// still verifies. The descriptor is read from r through the records the
// current Update call has staged.
func (c *Chain) RotateKey(r storage.Reader, w Writer, id LogID, next HeadKey, record *SigningKey) error {
	if err := id.Validate(); err != nil {
		return err
	}
	if err := next.validate(); err != nil {
		return err
	}
	if record != nil {
		if err := next.matches(*record); err != nil {
			return err
		}
	}
	return c.rotateKey(r, w, id, next, record)
}

// RotateSealedKey records next as RotateKey does, with its key record whose
// PKCS8 the proposer sealed under a database barrier after it matched the
// key (a barrier database's logs, owner ruling 1234). The sealed record
// cannot be decoded here, so only its version is checked against next.
func (c *Chain) RotateSealedKey(r storage.Reader, w Writer, id LogID, next HeadKey, record SigningKey) error {
	if err := id.Validate(); err != nil {
		return err
	}
	if err := next.validate(); err != nil {
		return err
	}
	if err := next.sealedMatches(record); err != nil {
		return err
	}
	return c.rotateKey(r, w, id, next, &record)
}

// rotateKey stages next, and its record when not nil, once both are checked.
func (c *Chain) rotateKey(r storage.Reader, w Writer, id LogID, next HeadKey, record *SigningKey) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	w = c.staging(w)

	if _, ok := c.logs[id]; !ok {
		return &LogNotFoundError{ID: id}
	}
	desc, err := readDescriptor(c.stagedGet(r), id)
	if err != nil {
		return err
	}
	if want := FirstKeyVersion + uint32(len(desc.Keys)); next.Version != want {
		return &KeyVersionConflictError{ID: id, Version: next.Version, Want: want}
	}
	desc.Keys = append(desc.Keys, next)
	body, _ := json.Marshal(desc)
	dk := descriptorKey(id)
	if err := w.Set(dk, body); err != nil {
		return &TableWriteError{Err: err}
	}
	if record != nil {
		if err := w.Set(keyKey(id, record.Version), record.PKCS8); err != nil {
			return &TableWriteError{Err: err}
		}
	}
	c.staged[string(dk)] = body
	return nil
}

// AppendEntries assigns entries the next indices of id from the Chain's
// in-memory head, and stages each entry, its leaf hash, every perfect
// subtree node the append completes and the new head into w. It returns the
// first assigned index. The leaf and node hashes come from the merkle
// library's compact range, which reports each node as the append completes
// it; nothing is read from storage.
func (c *Chain) AppendEntries(w Writer, id LogID, entries [][]byte) (first uint64, err error) {
	hashes := make([][]byte, len(entries))
	for i, e := range entries {
		hashes[i] = hasher.HashLeaf(e)
	}
	return c.appendBodies(w, id, hashes, entries)
}

// SealedLeaf is one entry of a sealed append: Hash is the entry's RFC 6962
// leaf hash, computed by the proposer over the plaintext, and Body is the
// entry sealed under the database's barrier key. Apply folds Hash into the
// tree and stores Body as given; it never sees the plaintext.
type SealedLeaf struct {
	Hash []byte
	Body []byte
}

// LeafHashError is returned when a sealed leaf's hash is not a SHA-256
// digest.
type LeafHashError struct {
	Index int
	Len   int
}

func (e *LeafHashError) Error() string {
	return fmt.Sprintf("vlog: sealed leaf %d hash is %d bytes, want %d", e.Index, e.Len, sha256.Size)
}

// LeafHash returns the RFC 6962 leaf hash of entry, the hash a proposer
// sends with a sealed entry so the tree is built over the plaintext.
func LeafHash(entry []byte) []byte {
	return hasher.HashLeaf(entry)
}

// AppendSealed appends leaves to the log id as AppendEntries does, folding
// each leaf's given hash into the tree and storing its body as opaque bytes.
// The resulting tree is the one AppendEntries builds over the plaintexts the
// hashes were computed from.
func (c *Chain) AppendSealed(w Writer, id LogID, leaves []SealedLeaf) (first uint64, err error) {
	hashes := make([][]byte, len(leaves))
	bodies := make([][]byte, len(leaves))
	for i, l := range leaves {
		if len(l.Hash) != sha256.Size {
			return 0, &LeafHashError{Index: i, Len: len(l.Hash)}
		}
		hashes[i], bodies[i] = l.Hash, l.Body
	}
	return c.appendBodies(w, id, hashes, bodies)
}

// appendBodies stores bodies at the next indices of the log id and folds
// hashes, one per body, into its tree.
func (c *Chain) appendBodies(w Writer, id LogID, hashes, bodies [][]byte) (first uint64, err error) {
	if err := id.Validate(); err != nil {
		return 0, err
	}
	if len(bodies) == 0 || len(bodies) > MaxAppendPerCommand {
		return 0, &AppendBatchError{Count: len(bodies)}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	w = c.staging(w)

	if c.auditInstanceLocked(id) {
		return 0, &ReservedLogError{ID: id}
	}
	st, ok := c.logs[id]
	if !ok {
		return 0, &LogNotFoundError{ID: id}
	}
	for i, e := range bodies {
		if err := w.Set(entryKey(id, st.size+uint64(i)), e); err != nil {
			return 0, &TableWriteError{Err: err}
		}
	}
	next, staged, err := appendLeafHashes(w, id, st, hashes)
	if err != nil {
		return 0, err
	}
	maps.Copy(c.staged, staged)
	c.logs[id] = next
	return st.size, nil
}

// appendLeaves stages leaves as the next leaves of id's tree, from st: every
// tree node they complete and the new head. It returns the state to install
// and the staged nodes by key, leaving st and c untouched, so a failed append
// changes nothing in memory. The leaves' bodies are the caller's to store.
func appendLeaves(w Writer, id LogID, st logState, leaves [][]byte) (logState, map[string][]byte, error) {
	hashes := make([][]byte, len(leaves))
	for i, e := range leaves {
		hashes[i] = hasher.HashLeaf(e)
	}
	return appendLeafHashes(w, id, st, hashes)
}

// appendLeafHashes folds the given leaf hashes into the tree of the log id.
func appendLeafHashes(w Writer, id LogID, st logState, hashes [][]byte) (logState, map[string][]byte, error) {
	// The range is built over a copy, so a failed append leaves st as it was.
	rng, err := factory.NewRange(0, st.size, append([][]byte(nil), st.hashes...))
	if err != nil {
		return logState{}, nil, &CorruptTableError{Key: string(logHeadKey(id)), Reason: err.Error()}
	}

	staged := make(map[string][]byte)
	var stageErr error
	visit := func(nid compact.NodeID, hash []byte) {
		if stageErr != nil {
			return
		}
		k := nodeKey(id, nid.Level, nid.Index)
		if err := w.Set(k, hash); err != nil {
			stageErr = &TableWriteError{Err: err}
			return
		}
		staged[string(k)] = hash
	}
	for _, h := range hashes {
		if err := rng.Append(h, visit); err != nil {
			return logState{}, nil, &CorruptTableError{Key: string(logHeadKey(id)), Reason: err.Error()}
		}
		if stageErr != nil {
			return logState{}, nil, stageErr
		}
	}

	size := st.size + uint64(len(hashes))
	rhashes := rng.Hashes()
	if err := w.Set(logHeadKey(id), encodeLogHead(size, st.lo, rhashes)); err != nil {
		return logState{}, nil, &TableWriteError{Err: err}
	}
	st.size, st.hashes = size, rhashes
	return st, staged, nil
}

// Checkpoint stages a signed checkpoint for id's tree at size, after
// checking that size is no larger than the log's and that root is the tree's
// root at size. The root is computed from the stored perfect subtrees
// covering [0, size), read from r through the nodes the current Update call
// has staged, so the answer does not depend on whether r sees the batch.
// The signature is not verified here: the proposing service and every client
// verify it, and apply stays independent of a verifier's version. A
// checkpoint is a record beside the tree, never a leaf of it, and a size has
// at most one.
func (c *Chain) Checkpoint(r storage.Reader, w Writer, id LogID, size uint64, root, signed []byte) error {
	if err := id.Validate(); err != nil {
		return err
	}
	if len(signed) == 0 {
		return &EmptyCheckpointError{Size: size}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	w = c.staging(w)

	st, ok := c.logs[id]
	if !ok {
		return &LogNotFoundError{ID: id}
	}
	if size > st.size {
		return &SizeOutOfRangeError{Size: size, Limit: st.size}
	}
	get := c.stagedGet(r)
	ck := checkpointKey(id, size)
	existing, err := get(ck)
	if err != nil {
		return &TableReadError{Err: err}
	}
	if existing != nil {
		return &CheckpointExistsError{Size: size}
	}

	var want []byte
	if size == st.size {
		want, err = rangeRoot(id, st.size, st.hashes)
	} else {
		want, err = rootAt(get, id, size)
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(want, root) {
		return &CheckpointRootMismatchError{Size: size}
	}

	if err := w.Set(ck, signed); err != nil {
		return &TableWriteError{Err: err}
	}
	c.staged[string(ck)] = signed
	return nil
}

// ExpireBodies deletes id's entry bodies in [lo, upper), where lo is the
// log's own low-watermark and upper is cutoff clamped to the log's size and
// to lo+MaxPrunePerCommand, then advances lo to upper. Leaf and node hashes
// stay, so the tree and every proof stay valid; an expired entry reads as
// expired. Both bounds come from the in-memory head alone, as Prune's do. It
// returns the number of bodies expired; the caller issues it again with the
// same cutoff to continue past the cap.
func (c *Chain) ExpireBodies(w Writer, id LogID, cutoff uint64) (expired int, err error) {
	if err := id.Validate(); err != nil {
		return 0, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	w = c.staging(w)

	if c.auditInstanceLocked(id) {
		// The audit instance's retention is audit Prune (OpAuditPrune),
		// which prunes its events through pkg/audit.
		return 0, &ReservedLogError{ID: id}
	}
	st, ok := c.logs[id]
	if !ok {
		return 0, &LogNotFoundError{ID: id}
	}
	if !st.allowExpire {
		return 0, &ExpireNotAllowedError{ID: id}
	}
	upper := min(cutoff, st.size, st.lo+MaxPrunePerCommand)
	if upper <= st.lo {
		return 0, nil
	}
	for index := st.lo; index < upper; index++ {
		if err := w.Delete(entryKey(id, index)); err != nil {
			return int(index - st.lo), &TableWriteError{Err: err}
		}
	}
	expired = int(upper - st.lo)
	if err := w.Set(logHeadKey(id), encodeLogHead(st.size, upper, st.hashes)); err != nil {
		return expired, &TableWriteError{Err: err}
	}
	st.lo = upper
	c.logs[id] = st
	return expired, nil
}

// DropDatabase reclaims the logs of tenantID's database: every record under
// each of its logs' prefixes (descriptor, head, entries, tree nodes,
// checkpoints and signing-key records) is deleted and the log forgotten, so a
// database created again under the name starts with no logs. The audit
// instance is never touched: its retention is audit Prune.
//
// One call deletes at most MaxPrunePerCommand of the logs' records, the
// descriptor and head of each log it finished counted among them, so a
// command stays bounded however many (empty) logs the database has; the
// caller repeats it until it reports 0. A log's descriptor and head go last
// and together: in the call that finishes its other records when the budget
// still covers both, else both stay for the next call, so a node restored
// between two calls finds every remaining log whole (restoreLogs refuses a
// descriptor without a head).
//
// The records it walks are r's merged with the current Update's staged
// writes and deletions: a log created, or entries, nodes, checkpoints or keys
// staged earlier in the same apply batch are reclaimed too, and a record the
// batch already deleted is neither deleted again nor counted, so the result
// does not depend on how commands are packed into batches.
func (c *Chain) DropDatabase(r storage.Reader, w Writer, tenantID, database, incarnation string) (deleted int, err error) {
	if tenantID == "" || database == "" || strings.ContainsRune(tenantID, '/') || strings.ContainsRune(database, '/') {
		return 0, &InvalidLogNameError{Name: tenantID + "/" + database}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	prefix := make([]byte, 0, len(LogTablePrefix)+len(tenantID)+len(database)+2)
	prefix = append(prefix, LogTablePrefix...)
	prefix = append(prefix, tenantID...)
	prefix = append(prefix, '/')
	prefix = append(prefix, database...)
	prefix = append(prefix, '/')
	audit := AuditLogID(tenantID)

	w = c.staging(w)
	it := r.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	cur := newBatchCursor(it, c.staged, prefix)
	var (
		complete []LogID
		current  LogID
		seen     bool
		budget   = MaxPrunePerCommand
	)
	exhausted := false
	for ok := cur.first(); ok; {
		key := cur.key
		id, idPrefix, parsed := parseLogPrefix(key)
		if !parsed {
			_ = it.Close()
			return deleted, &CorruptTableError{Key: string(key), Reason: "key outside any log's prefix"}
		}
		if id == audit {
			ok = cur.seek(prefixEnd(idPrefix))
			continue
		}
		if !seen || id != current {
			other, err := c.otherIncarnation(r, id, incarnation)
			if err != nil {
				_ = it.Close()
				return deleted, err
			}
			if other {
				ok = cur.seek(prefixEnd(idPrefix))
				continue
			}
		}
		if seen && id != current {
			// The previous log's body is gone: its descriptor and head
			// are deleted together, charged against the same budget, or
			// both stay for the next step.
			if budget < 2 {
				exhausted = true
				break
			}
			complete = append(complete, current)
			budget -= 2
		}
		current, seen = id, true
		if bytes.Equal(key, descriptorKey(id)) || bytes.Equal(key, logHeadKey(id)) {
			ok = cur.next()
			continue
		}
		if budget == 0 {
			exhausted = true
			break
		}
		if err := w.Delete(key); err != nil {
			_ = it.Close()
			return deleted, &TableWriteError{Err: err}
		}
		deleted++
		budget--
		ok = cur.next()
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return deleted, &TableReadError{Err: err}
	}
	if err := it.Close(); err != nil {
		return deleted, &TableReadError{Err: err}
	}
	if seen && !exhausted && budget >= 2 {
		complete = append(complete, current)
	}
	for _, id := range complete {
		for _, k := range [][]byte{logHeadKey(id), descriptorKey(id)} {
			if err := w.Delete(k); err != nil {
				return deleted, &TableWriteError{Err: err}
			}
			deleted++
		}
		delete(c.logs, id)
	}
	return deleted, nil
}

// otherIncarnation reports whether log id was created in another incarnation
// of its database than incarnation: a log that recorded one, and a different
// one, belongs to a database created again under the name since, and a drop
// of the earlier incarnation leaves it alone. A log that recorded none was
// created before incarnations were recorded and goes with any drop.
func (c *Chain) otherIncarnation(r storage.Reader, id LogID, incarnation string) (bool, error) {
	dk := descriptorKey(id)
	raw, err := c.stagedGet(r)(dk)
	if err != nil {
		return false, &TableReadError{Err: err}
	}
	if raw == nil {
		return false, nil
	}
	var desc Descriptor
	if err := json.Unmarshal(raw, &desc); err != nil {
		return false, &CorruptTableError{Key: string(dk), Reason: "malformed descriptor"}
	}
	return desc.Incarnation != "" && desc.Incarnation != incarnation, nil
}

// AuditDatabase and AuditLog name a tenant's audit instance: the log AuditLog
// in the tenant's reserved system database (lifecycle.SystemDatabase).
const (
	AuditDatabase = "system"
	AuditLog      = "audit"
)

// AuditLogID returns the LogID of tenantID's audit instance.
func AuditLogID(tenantID string) LogID {
	return LogID{TenantID: tenantID, Database: AuditDatabase, Log: AuditLog}
}

// IsAuditLog reports whether id names a tenant's audit instance.
// auditInstanceLocked reports whether id names a tenant's audit instance
// that exists: a log under the audit name whose state is the instance's.
// The audit name is reserved from the named-log Create, Append and
// ExpireBodies only then, so the reservation depends on committed state,
// not on the binary: before the instance exists those commands apply as
// they did before it, and the instance is created only by an audit append,
// which is proposed only once every replica is upgraded. The caller holds
// c.mu.
func (c *Chain) auditInstanceLocked(id LogID) bool {
	st, ok := c.logs[id]
	return ok && st.audit
}

func IsAuditLog(id LogID) bool {
	return id.Database == AuditDatabase && id.Log == AuditLog
}

// AuditDescriptor returns the descriptor of tenantID's audit instance whose
// leaf 0 is the audit event at sequence treeStart: it allows ExpireBodies
// (Prune), and nothing signs its heads until a key is rotated in.
func AuditDescriptor(tenantID string, treeStart uint64) Descriptor {
	return Descriptor{
		Origin:            AuditLogID(tenantID).String(),
		Hash:              HashSHA256,
		AllowExpireBodies: true,
		TreeStart:         treeStart,
		Audit:             true,
	}
}

// IncarnationRequest answers Request only from logs created under
// Incarnation, the incarnation of the database the log's name resolves to
// now. A request naming one log is answered *LogNotFoundError when that
// log's descriptor records another incarnation -- a log of an earlier
// database of the name that survived its drop -- and a ListRequest leaves
// such logs out. The descriptor is read in the same snapshot as the request,
// so the check and the answer see one commit.
type IncarnationRequest struct {
	Request     Request
	Incarnation string
	// Strict refuses legacy logs (no incarnation recorded) as another incarnation's.
	Strict bool
}

// owns reports whether desc belongs to the database incarnation q reads
// under: one that recorded that incarnation, or a legacy log that recorded
// none (created before incarnations were recorded, or while a replica of
// its group could not carry one), which belongs to whichever database holds
// its name, as otherIncarnation treats it for a drop.
func (q IncarnationRequest) owns(desc *Descriptor) bool {
	if q.Strict {
		return desc.Incarnation == q.Incarnation
	}
	return desc.Incarnation == "" || desc.Incarnation == q.Incarnation
}

func (q IncarnationRequest) read(r storage.Reader) (any, error) {
	if list, ok := q.Request.(ListRequest); ok {
		return q.readList(r, list)
	}
	if id, ok := requestLogID(q.Request); ok {
		desc, err := ReadDescriptor(r, id)
		if err != nil {
			return nil, err
		}
		if !q.owns(desc) {
			return nil, &LogNotFoundError{ID: id}
		}
	}
	return q.Request.read(r)
}

// readList answers list without the logs of another incarnation; legacy logs
// (no incarnation recorded) are listed.
func (q IncarnationRequest) readList(r storage.Reader, list ListRequest) (any, error) {
	ids, err := List(r, list.TenantID, list.Database)
	if err != nil {
		return nil, err
	}
	live := ids[:0:0]
	for _, id := range ids {
		desc, err := ReadDescriptor(r, id)
		if err != nil {
			return nil, err
		}
		if q.owns(desc) {
			live = append(live, id)
		}
	}
	return live, nil
}

// requestLogID returns the log req names, false for a request naming none.
func requestLogID(req Request) (LogID, bool) {
	switch q := req.(type) {
	case HeadRequest:
		return q.ID, true
	case GetRequest:
		return q.ID, true
	case InclusionRequest:
		return q.ID, true
	case ConsistencyRequest:
		return q.ID, true
	case DescriptorRequest:
		return q.ID, true
	case KeyRequest:
		return q.ID, true
	default:
		return LogID{}, false
	}
}

// AppendAudit appends one event to tenantID's linear chain exactly as Append
// does, and the record's bytes -- the marshaled event with its PrevHash -- as
// the next leaf of the tenant's audit instance. The instance's first append
// creates it, its descriptor recording the event's sequence as TreeStart
// (S₀), so leaf 0 commits through its PrevHash to the whole chain before it.
// The body is stored once, under the linear chain's key; the instance holds
// the tree.
func (c *Chain) AppendAudit(w Writer, tenantID string, encode Encoder) (seq uint64, err error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return 0, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	return c.appendEvent(w, tenantID, encode, true)
}

// AppendAuditOnce appends one audit event to tenantID's audit instance
// unless the instance already records once-marker key, and records the
// marker in the same batch as the event. The check reads the records this
// Update has staged before r, so two commands carrying the same key apply
// once whether they commit in one Update call or in two: the state machine,
// not the proposer, decides (go-qrdb#1783). appended is false, with seq 0,
// when the marker was already recorded.
func (c *Chain) AppendAuditOnce(r storage.Reader, w Writer, tenantID, key string, encode Encoder) (seq uint64, appended bool, err error) {
	if err := ValidateTenantID(tenantID); err != nil {
		return 0, false, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	mk := onceKey(AuditLogID(tenantID), key)
	have, err := c.stagedGet(r)(mk)
	if err != nil {
		return 0, false, &TableReadError{Err: err}
	}
	if len(have) > 0 {
		return 0, false, nil
	}
	if seq, err = c.appendEvent(w, tenantID, encode, true); err != nil {
		return 0, false, err
	}
	if err := c.staging(w).Set(mk, []byte{1}); err != nil {
		return 0, false, &TableWriteError{Err: err}
	}
	return seq, true, nil
}

// appendEvent appends one event to tenantID's linear chain and, when the
// tenant's audit instance exists or create is set, as the instance's next
// leaf, creating the instance with TreeStart at the event's sequence if it
// does not yet exist. Leaf i of the instance is therefore always the event at
// TreeStart+i, whichever opcode carried it. c.mu must be held.
func (c *Chain) appendEvent(w Writer, tenantID string, encode Encoder, create bool) (uint64, error) {
	id := AuditLogID(tenantID)
	st, exists := c.logs[id]
	if exists && !st.audit {
		// A log created under the audit name before the instance existed
		// is never reinterpreted and no instance is created over it: the
		// event only extends the linear chain, as it did before the
		// instance, so the tenant's trail keeps running.
		exists, create = false, false
	}
	head, body, err := c.appendLinear(w, tenantID, encode)
	if err != nil {
		return 0, err
	}
	if !exists && !create {
		c.heads[tenantID] = head
		return head.seq, nil
	}
	var descBody []byte
	if !exists {
		// A struct of strings, integers and a bool always marshals, and
		// always to the same bytes.
		descBody, _ = json.Marshal(AuditDescriptor(tenantID, head.seq))
		if err := w.Set(descriptorKey(id), descBody); err != nil {
			return 0, &TableWriteError{Err: err}
		}
		st = logState{allowExpire: true, treeStart: head.seq, audit: true}
	}
	next, staged, err := appendLeaves(w, id, st, [][]byte{body})
	if err != nil {
		return 0, err
	}
	if descBody != nil {
		c.staged[string(descriptorKey(id))] = descBody
	}
	maps.Copy(c.staged, staged)
	c.logs[id] = next
	c.heads[tenantID] = head
	return head.seq, nil
}
