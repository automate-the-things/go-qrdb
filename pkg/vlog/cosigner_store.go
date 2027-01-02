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

package vlog

import (
	"bytes"
	"context"
	"crypto"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/transparency-dev/merkle/proof"
)

// watchPrefix is the reserved namespace of the watch records of a co-signing
// node: watchPrefix + <tenant> + "/" + the hex SHA-256 of the log's origin.
const watchPrefix = "__sys:vlog_watch/"

// WatchDatabase stands where a log's database stands in the CreateKeyRequest
// and HeadSignerRequest of a cosigner key, so a provider never confuses the
// key with one of a log's own. No database can have the name.
const WatchDatabase = "__sys:vlog_watch"

// MaxConsistencyProof is the most hashes a consistency proof handed to a
// cosigner may have (c2sp.org/tlog-witness, add-checkpoint).
const MaxConsistencyProof = 63

// ParseAddCheckpoint parses the body of an add-checkpoint request
// (c2sp.org/tlog-witness): an old size line, the consistency proof's hashes in
// base64, one per line, an empty line, and the checkpoint. It refuses a body of
// another form with an InvalidCosignRequestError and leaves what the request
// asks for, the length of the proof included, to Watches.Cosign.
func ParseAddCheckpoint(body []byte) (oldSize uint64, consistency [][]byte, checkpoint []byte, err error) {
	malformed := func(reason string) (uint64, [][]byte, []byte, error) {
		return 0, nil, nil, &InvalidCosignRequestError{Reason: reason}
	}
	head, checkpoint, ok := bytes.Cut(body, []byte("\n\n"))
	if !ok {
		return malformed("no empty line before the checkpoint")
	}
	first, proofLines, hasProof := strings.Cut(string(head), "\n")
	digits, ok := strings.CutPrefix(first, "old ")
	oldSize, err = strconv.ParseUint(digits, 10, 64)
	if !ok || err != nil || strconv.FormatUint(oldSize, 10) != digits {
		return malformed("the first line is not an old size")
	}
	if !hasProof {
		return oldSize, nil, checkpoint, nil
	}
	for line := range strings.SplitSeq(proofLines, "\n") {
		// The decoder skips a carriage return, so only a line equal to the
		// hash's own encoding is canonical.
		hash, err := decodeCanonicalBase64(line)
		if err != nil || len(hash) != sha256.Size || base64.StdEncoding.EncodeToString(hash) != line {
			return malformed("consistency proof line " + strconv.Itoa(len(consistency)+1) + " is not a hash in base64")
		}
		consistency = append(consistency, hash)
	}
	return oldSize, consistency, checkpoint, nil
}

// WatchStore is the replicated store the watch records are kept in. Get
// answers nil for a key that holds nothing, and each conditional write returns
// only once it is committed. kvstore.AtomicKVStore satisfies it.
type WatchStore interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error
	PutIfAbsent(ctx context.Context, key string, value []byte) (stored bool, err error)
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (swapped bool, err error)
	CompareAndDelete(ctx context.Context, key string, expected []byte) (deleted bool, err error)
}

// Watch is a log a node cosigns, named by its origin.
type Watch struct {
	// Origin is the origin line of the log's checkpoints.
	Origin string `json:"origin"`

	// LogKeyName is the key name of the log's own signature line, and
	// LogKeys are the public keys trusted for it, PKIX DER.
	LogKeyName string   `json:"log_key_name"`
	LogKeys    [][]byte `json:"log_keys"`

	// Cosigners are the keys the node cosigns the log with.
	Cosigners []WatchCosigner `json:"cosigners"`

	// Signed is true once the node has accepted a checkpoint of the log.
	// Size and Root are the last one's.
	Signed bool   `json:"signed"`
	Size   uint64 `json:"size"`
	Root   []byte `json:"root,omitempty"`

	// Unreadable is set by a list on the entry of a record the node cannot
	// read. No other field of the entry is set.
	Unreadable *WatchRecordError `json:"unreadable,omitempty"`
}

// WatchCosigner is one key a node cosigns a watched log with. Name, Type and
// PublicKey are what the log's CosignerKey records.
type WatchCosigner struct {
	Name      string        `json:"name"`
	Type      SignatureType `json:"type"`
	PublicKey []byte        `json:"public_key"`
}

// watchRecord is a Watch as the store holds it, with the provider's reference
// to each key and, for the software provider, the key.
type watchRecord struct {
	Watch
	Keys []watchKey `json:"keys"`
}

// watchKey is the signing key of the cosigner at the same index.
type watchKey struct {
	Ref    string `json:"ref"`
	Record []byte `json:"record,omitempty"`
}

// Watches cosigns the checkpoints of the logs a node watches. Its records are
// in a replicated store, so a restart or a change of leader forgets nothing.
type Watches struct {
	store   WatchStore
	signers HeadSignerProvider
	now     func() time.Time
}

// NewWatches returns the watches kept in store. signers creates and uses the
// cosigner keys; the software provider reads them with WatchKeyReader.
func NewWatches(store WatchStore, signers HeadSignerProvider, now func() time.Time) *Watches {
	return &Watches{store: store, signers: signers, now: now}
}

// watchKeyReader reads a software cosigner key from its watch record.
type watchKeyReader struct{ store WatchStore }

// WatchKeyReader returns the SigningKeyReader of the cosigner keys in store.
func WatchKeyReader(store WatchStore) SigningKeyReader { return watchKeyReader{store: store} }

// ReadSigningKey reads the key at version of the watch id names by its origin.
func (r watchKeyReader) ReadSigningKey(ctx context.Context, id LogID, version uint32) (*SigningKey, error) {
	rec, _, err := loadWatch(ctx, r.store, id.TenantID, id.Log)
	if err != nil {
		return nil, err
	}
	if version == 0 || uint64(version) > uint64(len(rec.Keys)) || rec.Keys[version-1].Record == nil {
		return nil, &KeyNotFoundError{ID: id, Version: version}
	}
	return &SigningKey{Version: version, PKCS8: rec.Keys[version-1].Record}, nil
}

func watchTenantPrefix(tenantID string) string { return watchPrefix + tenantID + "/" }

func watchKeyOf(tenantID, origin string) string {
	sum := sha256.Sum256([]byte(origin))
	return watchTenantPrefix(tenantID) + hex.EncodeToString(sum[:])
}

// loadWatch reads the record of tenantID's watch of origin, and its bytes for
// the conditional write that follows.
func loadWatch(ctx context.Context, store WatchStore, tenantID, origin string) (*watchRecord, []byte, error) {
	raw, err := store.Get(ctx, watchKeyOf(tenantID, origin))
	if err != nil {
		return nil, nil, err
	}
	if raw == nil {
		return nil, nil, &WatchNotFoundError{Origin: origin}
	}
	rec, err := decodeWatch(watchKeyOf(tenantID, origin), raw)
	return rec, raw, err
}

// decodeWatch decodes a watch record. One that does not decode is the node's
// fault, and never an answer about the request that read it.
func decodeWatch(key string, raw []byte) (*watchRecord, error) {
	var rec watchRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, &CorruptTableError{Key: key, Reason: "watch record: " + err.Error()}
	}
	rec.Unreadable = nil
	if len(rec.Keys) != len(rec.Cosigners) {
		return nil, &CorruptTableError{Key: key, Reason: "watch record of " + strconv.Quote(rec.Origin) + " has " + strconv.Itoa(len(rec.Keys)) + " keys for " + strconv.Itoa(len(rec.Cosigners)) + " cosigners"}
	}
	sum := sha256.Sum256([]byte(rec.Origin))
	if !strings.HasSuffix(key, "/"+hex.EncodeToString(sum[:])) {
		return nil, &CorruptTableError{Key: key, Reason: "watch record is of another origin, " + strconv.Quote(rec.Origin)}
	}
	return &rec, nil
}

// Create starts tenantID's watch of w.Origin and makes a key for each of
// w.Cosigners, ML-DSA-44 where no type is named. A watch deleted and created
// again has new keys, so no key ever signs two histories of a log.
func (s *Watches) Create(ctx context.Context, tenantID string, w Watch) (*Watch, error) {
	rec := watchRecord{Watch: Watch{Origin: w.Origin, LogKeyName: w.LogKeyName, LogKeys: w.LogKeys, Cosigners: slices.Clone(w.Cosigners)}}
	if err := rec.validate(); err != nil {
		return nil, err
	}
	key := watchKeyOf(tenantID, w.Origin)
	held, err := s.store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if held != nil {
		return nil, &WatchExistsError{Origin: w.Origin}
	}
	for i := range rec.Cosigners {
		c := &rec.Cosigners[i]
		req := CreateKeyRequest{TenantID: tenantID, Database: WatchDatabase, Log: w.Origin, Type: c.Type, Version: uint32(i) + FirstKeyVersion}
		created, err := s.signers.CreateKey(ctx, req)
		if err != nil {
			return nil, err
		}
		t, pub, err := encodeCosignerKey(created.Public)
		if err != nil {
			return nil, err
		}
		if t != c.Type || created.Ref == "" {
			return nil, &InvalidSigningKeyError{Reason: "provider made a " + string(t) + " key with reference " + strconv.Quote(created.Ref) + ", want " + string(c.Type)}
		}
		c.PublicKey = pub
		k := watchKey{Ref: created.Ref}
		if created.Record != nil {
			k.Record = created.Record.PKCS8
		}
		rec.Keys = append(rec.Keys, k)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, &TableWriteError{Err: err}
	}
	stored, err := s.store.PutIfAbsent(ctx, key, raw)
	if err != nil {
		return nil, err
	}
	if !stored {
		return nil, &WatchExistsError{Origin: w.Origin}
	}
	return &rec.Watch, nil
}

// validate refuses a watch that could cosign nothing, and names the type of
// each cosigner that has none.
func (r *watchRecord) validate() error {
	if !validCosignerName(r.Origin) {
		return &InvalidWatchError{Reason: "invalid origin " + strconv.Quote(r.Origin)}
	}
	if !ValidKeyName(r.LogKeyName) {
		return &InvalidWatchError{Reason: "invalid log key name " + strconv.Quote(r.LogKeyName)}
	}
	if len(r.LogKeys) == 0 || len(r.LogKeys) > maxCosignatures {
		return &InvalidWatchError{Reason: strconv.Itoa(len(r.LogKeys)) + " log keys, want 1 to " + strconv.Itoa(maxCosignatures)}
	}
	if _, err := r.trusted(); err != nil {
		return err
	}
	if len(r.Cosigners) == 0 || len(r.Cosigners) > maxCosignatures {
		return &InvalidWatchError{Reason: strconv.Itoa(len(r.Cosigners)) + " cosigners, want 1 to " + strconv.Itoa(maxCosignatures)}
	}
	names := make(map[string]bool, len(r.Cosigners))
	for i := range r.Cosigners {
		c := &r.Cosigners[i]
		if c.Type == "" {
			c.Type = signatureMLDSA44
		}
		if _, ok := cosignAlgorithms[c.Type]; !ok {
			return &UnsupportedKeyTypeError{Type: string(c.Type)}
		}
		if !validCosignerName(c.Name) || names[c.Name] || c.Name == r.LogKeyName {
			return &InvalidWatchError{Reason: "cosigner name " + strconv.Quote(c.Name) + " is invalid or used twice"}
		}
		names[c.Name] = true
	}
	return nil
}

// trusted returns the log's keys.
func (r *watchRecord) trusted() ([]crypto.PublicKey, error) {
	keys := make([]crypto.PublicKey, 0, len(r.LogKeys))
	for _, der := range r.LogKeys {
		pub, err := x509.ParsePKIXPublicKey(der)
		if err != nil {
			return nil, &InvalidWatchError{Reason: "log key: " + err.Error()}
		}
		if _, err := publicSignatureType(pub); err != nil {
			return nil, err
		}
		keys = append(keys, pub)
	}
	return keys, nil
}

// List returns tenantID's watches in the order of their origins. A record the
// node cannot read does not hide the others: its entry has only Unreadable
// set, and stands before them.
func (s *Watches) List(ctx context.Context, tenantID string) ([]Watch, error) {
	var out []Watch
	err := s.store.Scan(ctx, watchTenantPrefix(tenantID), func(key string, value []byte) error {
		rec, err := decodeWatch(key, value)
		if err != nil {
			out = append(out, Watch{Unreadable: unreadableWatch(tenantID, key, value, err)})
			return nil
		}
		out = append(out, rec.Watch)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(out, func(a, b Watch) int { return strings.Compare(a.Origin, b.Origin) })
	return out, nil
}

// unreadableWatch names the record at key, which did not decode for cause. The
// origin is given only where the record still has the one its key is made of.
func unreadableWatch(tenantID, key string, raw []byte, cause error) *WatchRecordError {
	out := &WatchRecordError{Record: strings.TrimPrefix(key, watchTenantPrefix(tenantID)), Reason: cause.Error()}
	var corrupt *CorruptTableError
	if errors.As(cause, &corrupt) {
		out.Reason = corrupt.Reason
	}
	var named struct {
		Origin string `json:"origin"`
	}
	if err := json.Unmarshal(raw, &named); err == nil && watchKeyOf(tenantID, named.Origin) == key {
		out.Origin = named.Origin
	}
	return out
}

// Delete ends tenantID's watch of origin and removes its software keys. It
// does not read the record, so one that cannot be read can be removed. Where no
// log of that origin is watched, origin may be the WatchRecordError.Record of
// one of the tenant's records.
func (s *Watches) Delete(ctx context.Context, tenantID, origin string) error {
	deleted, err := s.deleteRecord(ctx, watchKeyOf(tenantID, origin))
	if err == nil && !deleted && isWatchRecordName(origin) {
		deleted, err = s.deleteRecord(ctx, watchTenantPrefix(tenantID)+origin)
	}
	if err == nil && !deleted {
		return &WatchNotFoundError{Origin: origin}
	}
	return err
}

// deleteRecord removes the record at key, and reports false where there is none.
func (s *Watches) deleteRecord(ctx context.Context, key string) (bool, error) {
	for {
		raw, err := s.store.Get(ctx, key)
		if err != nil || raw == nil {
			return false, err
		}
		deleted, err := s.store.CompareAndDelete(ctx, key, raw)
		if err != nil || deleted {
			return deleted, err
		}
	}
}

// isWatchRecordName tells whether name is the last part of a record's key, the
// lower-case hex of a SHA-256, so nothing else is ever put into a key.
func isWatchRecordName(name string) bool {
	sum, err := hex.DecodeString(name)
	return err == nil && len(sum) == sha256.Size && hex.EncodeToString(sum) == name
}

// Cosign cosigns note, a checkpoint of a log tenantID watches, and returns the
// signature lines of the node's cosigners. oldSize is the size the caller
// believes was cosigned last (0 for none) and consistency the proof from it.
//
// The checkpoint is recorded as the last one by a conditional write before any
// key signs it, so of two calls at once that extend the same checkpoint one is
// recorded and signed, and the other answers *StaleCheckpointError. A call
// that fails after the write has given out no signature; the caller asks again
// with the recorded size.
func (s *Watches) Cosign(ctx context.Context, tenantID string, note []byte, oldSize uint64, consistency [][]byte) ([]byte, error) {
	cp, err := ParseCheckpoint(note)
	if err != nil {
		return nil, &InvalidCosignRequestError{Reason: err.Error()}
	}
	if len(cp.Root) != sha256.Size {
		return nil, &InvalidCosignRequestError{Reason: "root hash is " + strconv.Itoa(len(cp.Root)) + " bytes, want " + strconv.Itoa(sha256.Size)}
	}
	if len(consistency) > MaxConsistencyProof {
		return nil, &InvalidCosignRequestError{Reason: strconv.Itoa(len(consistency)) + " consistency hashes, want at most " + strconv.Itoa(MaxConsistencyProof)}
	}
	for {
		rec, raw, err := loadWatch(ctx, s.store, tenantID, cp.Origin)
		if err != nil {
			return nil, err
		}
		if err := rec.verifyLog(cp); err != nil {
			return nil, err
		}
		if oldSize > cp.Size {
			return nil, &InvalidCosignRequestError{Reason: "old size " + strconv.FormatUint(oldSize, 10) + " above the checkpoint's size " + strconv.FormatUint(cp.Size, 10)}
		}
		if oldSize != rec.Size {
			return nil, &StaleCheckpointError{Size: rec.Size}
		}
		if err := extends(rec.Signed, rec.Size, rec.Root, cp, consistency); err != nil {
			return nil, err
		}
		signers, err := s.openSigners(ctx, tenantID, rec)
		if err != nil {
			return nil, err
		}
		rec.Signed, rec.Size, rec.Root = true, cp.Size, cp.Root
		next, err := json.Marshal(rec)
		if err != nil {
			return nil, &TableWriteError{Err: err}
		}
		swapped, err := s.store.CompareAndSwap(ctx, watchKeyOf(tenantID, cp.Origin), raw, next)
		if err != nil {
			return nil, err
		}
		if !swapped {
			continue
		}
		var lines []byte
		for _, c := range signers {
			line, err := c.cosign(cp, s.now())
			if err != nil {
				return nil, err
			}
			lines = append(lines, line...)
		}
		return lines, nil
	}
}

// verifyLog refuses a checkpoint no trusted key signed, and one with a line of
// a trusted key that does not verify. Lines of other keys are ignored.
func (r *watchRecord) verifyLog(cp *Checkpoint) error {
	keys, err := r.trusted()
	if err != nil {
		return err
	}
	signed := false
	for _, pub := range keys {
		_, _, found, err := cp.verify(r.LogKeyName, pub)
		if err != nil {
			return &UntrustedCheckpointError{Origin: r.Origin, Reason: err.Error()}
		}
		signed = signed || found
	}
	if !signed {
		return &UntrustedCheckpointError{Origin: r.Origin, Reason: "no signature by a trusted key named " + strconv.Quote(r.LogKeyName)}
	}
	return nil
}

// extends refuses a checkpoint that is not consistent with the last one, of
// size and root when signed is true.
func extends(signed bool, size uint64, root []byte, cp *Checkpoint, consistency [][]byte) error {
	refuse := func(reason string) error {
		return &CheckpointNotExtendingError{LastSize: size, Size: cp.Size, Reason: reason}
	}
	if cp.Size == 0 && !bytes.Equal(cp.Root, hasher.EmptyRoot()) {
		return refuse("size 0 with a root other than the empty-tree root")
	}
	if cp.Size < size {
		return refuse("smaller tree")
	}
	// The empty tree is consistent with every tree.
	if !signed || size == 0 {
		if len(consistency) != 0 {
			return refuse("a consistency proof from the empty tree")
		}
		return nil
	}
	if err := proof.VerifyConsistency(hasher, size, cp.Size, consistency, root, cp.Root); err != nil {
		return refuse(err.Error())
	}
	return nil
}

// openSigners returns a Cosigner for each key of rec.
func (s *Watches) openSigners(ctx context.Context, tenantID string, rec *watchRecord) ([]*Cosigner, error) {
	out := make([]*Cosigner, 0, len(rec.Keys))
	for i, c := range rec.Cosigners {
		signer, err := s.signers.HeadSigner(ctx, HeadSignerRequest{
			TenantID: tenantID, Database: WatchDatabase, Log: rec.Origin, KeyRef: rec.Keys[i].Ref, KeyVersion: uint32(i) + FirstKeyVersion,
		})
		if err != nil {
			return nil, watchKeyError(rec.Origin, c.Name, err)
		}
		cosigner, err := newCosignerKey(c.Name, contextSigner{ctx: ctx, signer: signer})
		if err != nil {
			return nil, watchKeyError(rec.Origin, c.Name, err)
		}
		if !bytes.Equal(cosigner.publicKey, c.PublicKey) {
			return nil, &WatchKeyError{Origin: rec.Origin, Cosigner: c.Name, Reason: "the provider's key is not the recorded one"}
		}
		out = append(out, cosigner)
	}
	return out, nil
}

// watchKeyError tells a key the node has lost from an answer about the log: a
// missing key would read as an unknown log, and an unusable one as a refused
// checkpoint. Any other failure to open a key, such as a sealed or unreachable
// provider, keeps its own type.
func watchKeyError(origin, cosigner string, err error) error {
	var (
		missing *KeyNotFoundError
		invalid *InvalidSigningKeyError
	)
	if errors.As(err, &missing) || errors.As(err, &invalid) {
		return &WatchKeyError{Origin: origin, Cosigner: cosigner, Reason: err.Error()}
	}
	return err
}

// contextSigner is a HeadSigner as the crypto.Signer a Cosigner signs with,
// for one call.
type contextSigner struct {
	ctx    context.Context
	signer HeadSigner
}

func (c contextSigner) Public() crypto.PublicKey { return c.signer.Public() }

func (c contextSigner) Sign(_ io.Reader, msg []byte, _ crypto.SignerOpts) ([]byte, error) {
	return c.signer.Sign(c.ctx, msg)
}
