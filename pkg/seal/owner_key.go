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

package seal

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// The owner-key strategy.
//
// The node makes its own root key and stores it only wrapped, once for each
// entry of the owner's list: a passkey or a recovery key. The owner's client
// makes and opens the wraps (sdk/go/ownerkey). The secret that opens a wrap
// never reaches the node, and the node cannot open or check a wrap: it checks
// the root key a client gives back, by the MAC of the sealed root-key record.
//
// A wrap is made as follows, with the algorithms its header names:
//
//	KEK  = HKDF(secret, salt, "go-qrdb/seal/owner-key/v1|" + barrier)
//	wrap = AEAD(KEK, root key, aad)
//	aad  = "go-qrdb/seal/owner-key/v1|" + header + barrier + node + entry
//
// where each of the four fields of aad is preceded by its length in bytes, 32
// bits big-endian. The wraps stand in one record beside the root key, so that
// replacing one is one write.

// StrategyOwnerKey keeps the root key wrapped for the owner's passkeys and
// recovery keys, which alone open it.
const StrategyOwnerKey StrategyID = "owner-key"

const (
	// ownerKeyPathSuffix is appended to RootKeyPath to form the key of the
	// wraps record. Like metadataPathSuffix it makes a sibling, never a child.
	ownerKeyPathSuffix = ".owner-keys"

	// ownerKeyRecordVersion is the format version of the wraps record.
	ownerKeyRecordVersion = 1

	// maxOwnerKeyWraps is the most entries a barrier has.
	maxOwnerKeyWraps = 16

	// ownerKeyEntrySize is the size of an entry's ID, a SHA-256 digest.
	ownerKeyEntrySize = 32

	// ownerKeySaltSize is the size of the salt of a wrap.
	ownerKeySaltSize = 32

	// ownerKeyRootKeySize is the size of the root key a wrap holds, and of
	// the key that wraps it.
	ownerKeyRootKeySize = 32
)

// ownerKeyAEADs and ownerKeyKDFs are the algorithms a new wrap is made with,
// the preferred one first.
var (
	ownerKeyAEADs = []string{algparams.AES256GCM}
	ownerKeyKDFs  = []string{algparams.HKDFSHA256}
)

// OwnerKeyAlgorithms is what the owner's client can compute, by the
// identifiers of pkg/crypto/algparams. A wrap is only made with an algorithm
// the client has.
type OwnerKeyAlgorithms struct {
	AEAD []string `json:"aead"`
	KDF  []string `json:"kdf"`
}

// OwnerKeyWrap is a root key wrapped for one entry. It holds no secret.
type OwnerKeyWrap struct {
	// Entry is the entry's ID, 32 bytes: for a passkey the SHA-256 of its
	// credential ID.
	Entry []byte `json:"entry"`
	// Algorithms is the algparams.Header the wrap was made with, in its
	// stored form.
	Algorithms []byte `json:"algorithms"`
	// Salt is the 32 random bytes this wrap's key was derived with.
	Salt []byte `json:"salt"`
	// Ciphertext is the wrapped root key as the AEAD returns it: nonce,
	// ciphertext and tag.
	Ciphertext []byte `json:"ciphertext"`
}

// ownerKeyRecord is the stored record of a barrier's wraps. Barrier and Node
// are the names the wraps are bound to.
type ownerKeyRecord struct {
	Version int            `json:"version"`
	Barrier string         `json:"barrier"`
	Node    string         `json:"node"`
	Wraps   []OwnerKeyWrap `json:"wraps"`
}

// index returns the position of entry's wrap, or -1.
func (r *ownerKeyRecord) index(entry []byte) int {
	return slices.IndexFunc(r.Wraps, func(w OwnerKeyWrap) bool { return bytes.Equal(w.Entry, entry) })
}

// OwnerKeyOpening is what a client needs to open a barrier with one entry.
type OwnerKeyOpening struct {
	// Barrier and Node are the names the wrap was bound to. The client opens
	// the wrap with the names it expects, not with these.
	Barrier string `json:"barrier"`
	Node    string `json:"node"`
	// Wrap is the entry's present wrap.
	Wrap OwnerKeyWrap `json:"wrap"`
	// NextAlgorithms is the header the new wrap is made with.
	NextAlgorithms []byte `json:"next_algorithms"`
}

// OwnerKeySeal is the seal of a new barrier between its two steps. It holds
// the new root key in protected memory; nothing is stored yet. End it with
// Finish or Discard. It is safe for concurrent use.
type OwnerKeySeal struct {
	barrier    *StorageBarrier
	record     ownerKeyRecord
	sealed     *SealedRootKey
	algorithms []byte

	mu      sync.Mutex
	rootKey *secure.Buffer
}

// BeginOwnerKeySeal makes the root key of a new owner-key barrier and hands it
// to the caller, for the owner's client to wrap for each entry. barrier is the
// barrier's cluster-wide name and node the ID of this node; every wrap is
// bound to both. client is what the client can compute.
//
// Nothing is stored and the barrier does not change until Finish, so an
// abandoned seal leaves nothing behind once it is discarded.
//
// It returns ErrAlreadyInitialized for a barrier that has a root key,
// *OwnerKeyNoCommonAlgorithmError, and *kvstore.GuardedBatchUnsupportedError
// for a storage backend that cannot write the records in one step.
func (b *StorageBarrier) BeginOwnerKeySeal(ctx context.Context, barrier, node string, client OwnerKeyAlgorithms) (*OwnerKeySeal, error) {
	if barrier == "" || node == "" {
		return nil, &OwnerKeyRecordError{Reason: "a wrap is bound to a barrier name and a node ID, and one is empty"}
	}
	if b.rolledBack.Load() {
		return nil, ErrRestartRequired
	}
	algorithms, err := chooseOwnerKeyAlgorithms(client)
	if err != nil {
		return nil, err
	}
	if _, err := b.ownerKeyBatch(); err != nil {
		return nil, err
	}
	exists, err := b.base.Exists(ctx, b.config.RootKeyPath)
	if err != nil {
		return nil, fmt.Errorf("begin owner-key seal: look for a root key: %w", err)
	}
	if exists {
		return nil, ErrAlreadyInitialized
	}
	rootKey, sealed, err := newOwnerKeyRoot(ctx, b.config.DeploymentID, b.config.AEADProvider)
	if err != nil {
		return nil, fmt.Errorf("begin owner-key seal: make the root key: %w", err)
	}
	return &OwnerKeySeal{
		barrier:    b,
		record:     ownerKeyRecord{Version: ownerKeyRecordVersion, Barrier: barrier, Node: node},
		sealed:     sealed,
		algorithms: algorithms,
		rootKey:    rootKey,
	}, nil
}

// newOwnerKeyRoot has an EpochBarrier of its own, which it then seals, make a
// root key and the sealed record that authenticates it.
func newOwnerKeyRoot(ctx context.Context, deploymentID uint64, aead AEADProvider) (*secure.Buffer, *SealedRootKey, error) {
	epochConfig := quicraftseal.DefaultBarrierConfig(deploymentID)
	if aead != nil {
		epochConfig.AEADProvider = aead
	}
	maker, err := quicraftseal.NewBarrier(epochConfig)
	if err != nil {
		return nil, nil, err
	}
	capture := &ownerKeyCapture{}
	if err := maker.Initialize(ctx, capture, Credentials{}); err != nil {
		capture.rootKey.Destroy()
		return nil, nil, err
	}
	sealed := maker.SealedRootKeyData()
	if err := maker.Seal(); err != nil {
		capture.rootKey.Destroy()
		return nil, nil, err
	}
	return capture.rootKey, sealed, nil
}

// Algorithms returns the header every wrap of this seal is made with.
func (s *OwnerKeySeal) Algorithms() []byte { return bytes.Clone(s.algorithms) }

// WithBytes calls fn with the new root key, as secure.Buffer.WithBytes does.
// It returns *secure.NilBufferError once the seal is finished or discarded.
func (s *OwnerKeySeal) WithBytes(fn func([]byte) error) error {
	s.mu.Lock()
	rootKey := s.rootKey
	s.mu.Unlock()
	return rootKey.WithBytes(fn)
}

// Discard wipes the root key and ends the seal. It does nothing after Finish.
func (s *OwnerKeySeal) Discard() {
	s.take().Destroy()
}

// take hands the root key to the one caller that ends the seal; every later
// caller gets nil.
func (s *OwnerKeySeal) take() *secure.Buffer {
	s.mu.Lock()
	defer s.mu.Unlock()
	rootKey := s.rootKey
	s.rootKey = nil
	return rootKey
}

// Finish stores the wraps the owner's client made, 1 to 16 of them, with the
// sealed root key in one step, and opens the barrier. The node cannot check
// that a wrap opens; the client does before it sends it.
//
// The seal is over whatever Finish returns, and its root key is wiped. When
// the records were not stored the barrier is not initialized. When they were
// and only the opening failed, it is, and the wraps open it.
//
// It returns ErrAlreadyInitialized when another initialization stored a root
// key since the seal began, and ErrRestartRequired when one failed since and
// was rolled back.
func (s *OwnerKeySeal) Finish(ctx context.Context, wraps []OwnerKeyWrap) error {
	b := s.barrier
	rootKey := s.take()
	if rootKey == nil {
		return &OwnerKeySealUsedError{}
	}
	defer rootKey.Destroy()
	// One step against the rollback of another initialization, which takes the
	// same lock before it deletes the records.
	release := b.lockRootKey()
	defer release()
	if err := s.store(ctx, wraps); err != nil {
		b.auditOwnerKey("initialize", nil, err)
		return err
	}
	b.auditOwnerKey("initialize", nil, nil)
	b.logger.Info("barrier initialized",
		slog.String("strategy", string(StrategyOwnerKey)), slog.Int("wraps", len(wraps)))
	b.setStrategy(StrategyOwnerKey, ownerKeyStrategy{})
	if err := b.unsealFromRootKeyLocked(ctx, rootKey, StrategyOwnerKey, release); err != nil {
		b.auditOwnerKey("unseal", nil, err)
		return fmt.Errorf("finish owner-key seal: open the barrier: %w", err)
	}
	return nil
}

// store writes the sealed root key, the wraps and the metadata in one batch,
// provided that the barrier has no root key and no wraps and no initialization
// of it was rolled back. The caller holds rootKeyRewrap.
func (s *OwnerKeySeal) store(ctx context.Context, wraps []OwnerKeyWrap) error {
	b := s.barrier
	if b.rolledBack.Load() {
		return ErrRestartRequired
	}
	if len(wraps) == 0 || len(wraps) > maxOwnerKeyWraps {
		return &OwnerKeyWrapInvalidError{
			Reason: fmt.Sprintf("a barrier has 1 to %d wraps, not %d", maxOwnerKeyWraps, len(wraps)),
		}
	}
	record := s.record
	for _, w := range wraps {
		if err := w.validate(); err != nil {
			return err
		}
		if record.index(w.Entry) >= 0 {
			return &OwnerKeyWrapInvalidError{Reason: "two wraps for one entry"}
		}
		record.Wraps = append(record.Wraps, w)
	}
	batch, err := b.ownerKeyBatch()
	if err != nil {
		return err
	}
	initAt := time.Now().UTC()
	rootBlob, err := json.Marshal(s.sealed)
	if err != nil {
		return fmt.Errorf("finish owner-key seal: encode the root-key record: %w", err)
	}
	wrapsBlob, err := json.Marshal(&record)
	if err != nil {
		return fmt.Errorf("finish owner-key seal: encode the wraps: %w", err)
	}
	metaBlob, err := json.Marshal(barrierMetadata{InitializedAt: initAt})
	if err != nil {
		return fmt.Errorf("finish owner-key seal: encode the barrier metadata: %w", err)
	}
	// A guard without a value requires its key to be absent.
	stored, err := batch.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: b.config.RootKeyPath}, {Key: b.ownerKeyPath()}},
		[]kvstore.KV{
			{Key: b.config.RootKeyPath, Value: rootBlob},
			{Key: b.ownerKeyPath(), Value: wrapsBlob},
			{Key: b.metadataPath(), Value: metaBlob},
		})
	if err != nil {
		return fmt.Errorf("finish owner-key seal: write the key records: %w", err)
	}
	if !stored {
		return ErrAlreadyInitialized
	}
	b.initializedAt.Store(initAt)
	return nil
}

// BeginOwnerKeyOpen returns the wrap of entry for the owner's client to open.
// It changes nothing. Whoever asks gets the wrap: the caller decides who may.
//
// It returns ErrAlreadyUnsealed for an open barrier, *OwnerKeyNotListedError
// for an entry without a wrap, and *OwnerKeyNoCommonAlgorithmError when the
// client cannot open the wrap or make a new one.
func (b *StorageBarrier) BeginOwnerKeyOpen(ctx context.Context, entry []byte, client OwnerKeyAlgorithms) (OwnerKeyOpening, error) {
	if !b.IsSealed() {
		return OwnerKeyOpening{}, ErrAlreadyUnsealed
	}
	if _, err := b.ownerKeySealedRoot(ctx); err != nil {
		return OwnerKeyOpening{}, err
	}
	_, record, err := b.loadOwnerKeys(ctx)
	if err != nil {
		return OwnerKeyOpening{}, err
	}
	i := record.index(entry)
	if i < 0 {
		return OwnerKeyOpening{}, &OwnerKeyNotListedError{}
	}
	wrap := record.Wraps[i]
	header, err := wrap.header()
	if err != nil {
		return OwnerKeyOpening{}, err
	}
	if _, err := commonOwnerKeyAlgorithm("AEAD", []string{header.AEAD}, client.AEAD); err != nil {
		return OwnerKeyOpening{}, err
	}
	if _, err := commonOwnerKeyAlgorithm("KDF", []string{header.KDF}, client.KDF); err != nil {
		return OwnerKeyOpening{}, err
	}
	next, err := chooseOwnerKeyAlgorithms(client)
	if err != nil {
		return OwnerKeyOpening{}, err
	}
	return OwnerKeyOpening{Barrier: record.Barrier, Node: record.Node, Wrap: wrap, NextAlgorithms: next}, nil
}

// FinishOwnerKeyOpen opens the barrier with the root key a client recovered
// from opened, the wrap BeginOwnerKeyOpen returned, and replaces that wrap by
// next, which holds the same key under a fresh salt. rootKey is consumed: it
// is wiped whatever FinishOwnerKeyOpen returns.
//
// It finishes only the open that began with the wrap now stored. When another
// open or a replacement has changed the entry's wrap since, it is refused with
// *OwnerKeyWrapInvalidError and changes nothing: begin again.
//
// The key is checked first, so a wrong one is refused with
// *OwnerKeyMismatchError, changes nothing and delays no later attempt. The
// wrap is replaced in one write before the barrier opens. The earlier wrap
// stays in the store's files, as after ReplaceOwnerKeyWrap.
//
// The check, the replacement and the opening are one step against
// DropOwnerKeyWrap: after a drop of the entry the open is refused with
// *OwnerKeyNotListedError, and a drop that comes later waits until the barrier
// is open or the open has failed.
func (b *StorageBarrier) FinishOwnerKeyOpen(ctx context.Context, rootKey *secure.Buffer, opened, next OwnerKeyWrap) error {
	defer rootKey.Destroy()
	if !b.IsSealed() {
		return ErrAlreadyUnsealed
	}
	if err := b.finishOwnerKeyOpen(ctx, rootKey, opened, next); err != nil {
		b.auditOwnerKey("unseal", next.Entry, err)
		return err
	}
	b.logger.Info("barrier unsealed", slog.String("strategy", string(StrategyOwnerKey)))
	return nil
}

func (b *StorageBarrier) finishOwnerKeyOpen(ctx context.Context, rootKey *secure.Buffer, opened, next OwnerKeyWrap) error {
	release := b.lockRootKey()
	defer release()
	if !b.IsSealed() {
		return ErrAlreadyUnsealed
	}
	sealed, err := b.ownerKeySealedRoot(ctx)
	if err != nil {
		return err
	}
	if err := rootKey.WithBytes(func(key []byte) error {
		return b.checkOwnerRootKey(key, sealed)
	}); err != nil {
		return err
	}
	if err := b.ReplaceOwnerKeyWrap(ctx, opened, next); err != nil {
		return err
	}
	b.setStrategy(StrategyOwnerKey, ownerKeyStrategy{})
	return b.unsealFromRootKeyLocked(ctx, rootKey, StrategyOwnerKey, release)
}

// checkOwnerRootKey reports whether key is the root key sealed was made with,
// by the MAC sealed carries. It never reaches the EpochBarrier's own unseal,
// which counts a failed attempt and delays the next one.
func (b *StorageBarrier) checkOwnerRootKey(key []byte, sealed *SealedRootKey) error {
	if len(key) != ownerKeyRootKeySize {
		return &OwnerKeyMismatchError{}
	}
	if len(sealed.StateMAC) == 0 {
		return ErrCorruptRootKey
	}
	check := *sealed
	check.StateMAC = nil
	if err := quicraftseal.StampSealedStateMACWithRootKey(key, b.config.DeploymentID, &check); err != nil {
		return fmt.Errorf("check the owner's root key: %w", err)
	}
	if !hmac.Equal(check.StateMAC, sealed.StateMAC) {
		return &OwnerKeyMismatchError{}
	}
	return nil
}

// ReplaceOwnerKeyWrap replaces replaced, the stored wrap of next.Entry, by next
// in one write. It refuses an entry that has no wrap with
// *OwnerKeyNotListedError. When another wrap than replaced is stored for the
// entry, or next has the salt of the stored one, it is refused with
// *OwnerKeyWrapInvalidError and changes nothing. The node cannot check that
// next holds the root key.
//
// The barrier hands out next from then on. The bytes of replaced stay in the
// store's files until the caller has retired them, and hold the same root key:
// whoever reads those files and has the secret of replaced can open it.
func (b *StorageBarrier) ReplaceOwnerKeyWrap(ctx context.Context, replaced, next OwnerKeyWrap) error {
	if err := next.validate(); err != nil {
		return err
	}
	err := b.updateOwnerKeys(ctx, func(record *ownerKeyRecord) error {
		i := record.index(next.Entry)
		if i < 0 {
			return &OwnerKeyNotListedError{}
		}
		if !record.Wraps[i].equal(&replaced) {
			return &OwnerKeyWrapInvalidError{Reason: "the wrap to replace is not the one stored for the entry"}
		}
		if bytes.Equal(record.Wraps[i].Salt, next.Salt) {
			return &OwnerKeyWrapInvalidError{Reason: "the new wrap has the salt of the old one"}
		}
		record.Wraps[i] = next
		return nil
	})
	b.auditOwnerKey("replace-owner-key-wrap", next.Entry, err)
	return err
}

// DropOwnerKeyWrap deletes the wrap of entry from the barrier's record, on a
// sealed barrier too, so that BeginOwnerKeyOpen hands it out no longer. It
// refuses an entry that has no wrap with *OwnerKeyNotListedError and the last
// wrap with *LastOwnerKeyError.
//
// The root key stays the same, and the bytes of the dropped wrap stay in the
// store's files until the caller has retired them: whoever reads those files
// and has the entry's secret can still open the wrap.
//
// It waits for an open that is finishing: once it returns, no open with the
// dropped wrap finishes on this barrier. A barrier that is open stays open.
func (b *StorageBarrier) DropOwnerKeyWrap(ctx context.Context, entry []byte) error {
	release := b.lockRootKey()
	defer release()
	err := b.updateOwnerKeys(ctx, func(record *ownerKeyRecord) error {
		i := record.index(entry)
		if i < 0 {
			return &OwnerKeyNotListedError{}
		}
		if len(record.Wraps) == 1 {
			return &LastOwnerKeyError{}
		}
		record.Wraps = slices.Delete(record.Wraps, i, i+1)
		return nil
	})
	b.auditOwnerKey("drop-owner-key-wrap", entry, err)
	return err
}

// updateOwnerKeys applies change to the stored wraps in one write. When
// another writer changed the record in between, change runs again on what that
// writer stored. The write replaces the record's value; the store's files keep
// the earlier one until the caller has retired it.
func (b *StorageBarrier) updateOwnerKeys(ctx context.Context, change func(*ownerKeyRecord) error) error {
	batch, err := b.ownerKeyBatch()
	if err != nil {
		return err
	}
	if _, err := b.ownerKeySealedRoot(ctx); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		blob, record, err := b.loadOwnerKeys(ctx)
		if err != nil {
			return err
		}
		if err := change(record); err != nil {
			return err
		}
		next, err := json.Marshal(record)
		if err != nil {
			return fmt.Errorf("encode the owner-key wraps: %w", err)
		}
		stored, err := batch.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{{Key: b.ownerKeyPath(), Value: blob}},
			[]kvstore.KV{{Key: b.ownerKeyPath(), Value: next}})
		if err != nil {
			return fmt.Errorf("write the owner-key wraps: %w", err)
		}
		if stored {
			return nil
		}
	}
}

// loadOwnerKeys reads the wraps record, with the bytes it is stored as.
func (b *StorageBarrier) loadOwnerKeys(ctx context.Context) ([]byte, *ownerKeyRecord, error) {
	blob, err := b.base.Get(ctx, b.ownerKeyPath())
	switch {
	case errors.Is(err, ErrSecretNotFound), err == nil && len(blob) == 0:
		return nil, nil, &OwnerKeyRecordError{Reason: "the barrier has none"}
	case err != nil:
		return nil, nil, fmt.Errorf("read the owner-key wraps: %w", err)
	}
	var record ownerKeyRecord
	if err := json.Unmarshal(blob, &record); err != nil {
		return nil, nil, &OwnerKeyRecordError{Reason: "not readable", Err: err}
	}
	if record.Version != ownerKeyRecordVersion {
		return nil, nil, &OwnerKeyRecordError{Reason: fmt.Sprintf("unknown version %d", record.Version)}
	}
	return blob, &record, nil
}

// ownerKeySealedRoot reads the sealed root-key record and refuses one of
// another strategy.
func (b *StorageBarrier) ownerKeySealedRoot(ctx context.Context) (*SealedRootKey, error) {
	blob, err := b.persistedRootKeyBlob(ctx)
	if err != nil {
		return nil, err
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(blob, &sealed); err != nil {
		return nil, ErrCorruptRootKey
	}
	if sealed.Strategy != StrategyOwnerKey {
		return nil, &UnsealStrategyMismatchError{Sealed: sealed.Strategy, Requested: StrategyOwnerKey}
	}
	return &sealed, nil
}

// ownerKeyPath returns the storage key of the wraps record.
func (b *StorageBarrier) ownerKeyPath() string {
	return b.config.RootKeyPath + ownerKeyPathSuffix
}

// ownerKeyBatch returns the backend's guarded batch, through which every write
// of the wraps goes.
func (b *StorageBarrier) ownerKeyBatch() (guardedBatchBackend, error) {
	batch, ok := b.base.(guardedBatchBackend)
	if !ok || !b.HasGuardedBatch() {
		return nil, &kvstore.GuardedBatchUnsupportedError{Err: ErrGuardedBatchUnsupported}
	}
	return batch, nil
}

// auditOwnerKey records an owner-key operation: "allow" without an error,
// "deny" with one. entry is a digest and is nil where none applies.
func (b *StorageBarrier) auditOwnerKey(action string, entry []byte, err error) {
	details := map[string]string{"strategy": string(StrategyOwnerKey)}
	if len(entry) == ownerKeyEntrySize {
		details["entry"] = hex.EncodeToString(entry)
	}
	outcome := "allow"
	if err != nil {
		outcome = "deny"
		details["error"] = err.Error()
	}
	b.Audit(action, outcome, details)
}

// equal reports whether w and other are the same wrap.
func (w *OwnerKeyWrap) equal(other *OwnerKeyWrap) bool {
	return bytes.Equal(w.Entry, other.Entry) && bytes.Equal(w.Algorithms, other.Algorithms) &&
		bytes.Equal(w.Salt, other.Salt) && bytes.Equal(w.Ciphertext, other.Ciphertext)
}

// header reads the algorithms w names.
func (w *OwnerKeyWrap) header() (algparams.Header, error) {
	header, rest, err := algparams.Parse(w.Algorithms)
	if err != nil {
		return algparams.Header{}, &OwnerKeyWrapInvalidError{Reason: "algorithms", Err: err}
	}
	if len(rest) != 0 || header.AEAD == "" || header.KDF == "" || header.MAC != "" ||
		header.KDFOutputLength != ownerKeyRootKeySize {
		return algparams.Header{}, &OwnerKeyWrapInvalidError{Reason: "the header does not name one derivation of a 256-bit key and one AEAD"}
	}
	return header, nil
}

// validate refuses a wrap no client could open. Whether it opens is for the
// client to know.
func (w *OwnerKeyWrap) validate() error {
	header, err := w.header()
	if err != nil {
		return err
	}
	if len(w.Entry) != ownerKeyEntrySize {
		return &OwnerKeyWrapInvalidError{Reason: "the entry is not a SHA-256 digest"}
	}
	if len(w.Salt) != ownerKeySaltSize {
		return &OwnerKeyWrapInvalidError{Reason: fmt.Sprintf("the salt is not %d bytes", ownerKeySaltSize)}
	}
	// The key is no key: the AEAD is built for the length it adds.
	aead, err := header.NewAEAD(make([]byte, ownerKeyRootKeySize))
	if err != nil {
		return &OwnerKeyWrapInvalidError{Reason: "algorithms", Err: err}
	}
	if len(w.Ciphertext) != ownerKeyRootKeySize+aead.Overhead() {
		return &OwnerKeyWrapInvalidError{Reason: "the ciphertext does not have the length of a wrapped root key"}
	}
	return nil
}

// chooseOwnerKeyAlgorithms returns the header a new wrap is made with: the
// first algorithm of each kind that the client has too.
func chooseOwnerKeyAlgorithms(client OwnerKeyAlgorithms) ([]byte, error) {
	aead, err := commonOwnerKeyAlgorithm("AEAD", ownerKeyAEADs, client.AEAD)
	if err != nil {
		return nil, err
	}
	kdf, err := commonOwnerKeyAlgorithm("KDF", ownerKeyKDFs, client.KDF)
	if err != nil {
		return nil, err
	}
	return algparams.Header{AEAD: aead, KDF: kdf, KDFOutputLength: ownerKeyRootKeySize}.MarshalBinary()
}

func commonOwnerKeyAlgorithm(use string, accepted, client []string) (string, error) {
	for _, name := range accepted {
		if slices.Contains(client, name) {
			return name, nil
		}
	}
	return "", &OwnerKeyNoCommonAlgorithmError{Use: use, Accepted: slices.Clone(accepted)}
}

// Compile-time interface checks.
var (
	_ SealingStrategy = ownerKeyStrategy{}
	_ SealingStrategy = (*ownerKeyCapture)(nil)
)

// ownerKeyStrategy stands for the owner-key strategy where a barrier looks its
// strategy up. It has no key material and opens nothing.
type ownerKeyStrategy struct{}

func (ownerKeyStrategy) ID() StrategyID       { return StrategyOwnerKey }
func (ownerKeyStrategy) Available() bool      { return true }
func (ownerKeyStrategy) HardwareBacked() bool { return false }
func (ownerKeyStrategy) Close() error         { return nil }

func (ownerKeyStrategy) SealRootKey(context.Context, []byte, Credentials) (*SealedRootKey, error) {
	return nil, &OwnerKeyCeremonyRequiredError{}
}

func (ownerKeyStrategy) UnsealRootKey(context.Context, *SealedRootKey, Credentials) ([]byte, error) {
	return nil, &OwnerKeyCeremonyRequiredError{}
}

func (ownerKeyStrategy) BarrierEncryptor(context.Context, []byte) (SymmetricEncrypter, error) {
	return nil, nil
}

// ownerKeyCapture is the strategy BeginOwnerKeySeal initializes with: it keeps
// the root key in protected memory instead of sealing it.
type ownerKeyCapture struct {
	ownerKeyStrategy
	rootKey *secure.Buffer
}

func (c *ownerKeyCapture) SealRootKey(_ context.Context, rootKey []byte, _ Credentials) (*SealedRootKey, error) {
	buf, err := secure.NewBuffer(len(rootKey))
	if err != nil {
		return nil, err
	}
	if err := buf.WithBytes(func(dst []byte) error {
		copy(dst, rootKey)
		return nil
	}); err != nil {
		buf.Destroy()
		return nil, err
	}
	c.rootKey = buf
	return &SealedRootKey{Version: 1, Strategy: StrategyOwnerKey}, nil
}
