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

package seal

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/sealhook"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// A tenant's bootstrap record lies beside its sealed root key in the node's
// own store, outside the encrypted region, so it is readable while the tenant
// is sealed. It names the sealed key by a digest and is authenticated under
// that key. Every unseal checks it before the barrier serves anything.
//
// pkg/tenant owns its format (sealhook.BootstrapRecordKeeper). This file
// stores it and runs the check.
//
// A re-wrap replaces the sealed key and the record, which are two keys of the
// store. The new record is therefore written first, under the pending key,
// and moved into place after the sealed key: a crash at any point leaves a
// record that matches the sealed key the store holds.

const (
	// bootstrapRecordSuffix is appended to the root key path to form the
	// record's storage key: a "." sibling, as wrappedRootKeyPathSuffix is.
	bootstrapRecordSuffix = ".bootstrap-record"

	// bootstrapRecordPendingSuffix names the record of a re-wrap in flight.
	bootstrapRecordPendingSuffix = ".bootstrap-record.pending"

	// sealedKeyDigestLabel separates the sealed key's digest from every other
	// SHA-256 the module takes, and names the encoding's version.
	sealedKeyDigestLabel = "qrdb/seal/sealed-key-digest/v1"
)

// bootstrapRecords is the keeper of one tenant barrier's record.
type bootstrapRecords struct {
	tenantID string
	keeper   sealhook.BootstrapRecordKeeper
}

func init() {
	sealhook.KeepBootstrapRecords = func(registry any, keeper sealhook.BootstrapRecordKeeper) {
		if r, ok := registry.(*BarrierRegistry); ok && r != nil {
			r.keepBootstrapRecords(keeper)
		}
	}
	sealhook.ForgetBootstrapRecord = func(ctx context.Context, backend any, rootKeyPath string) error {
		base, ok := backend.(StorageBackend)
		if !ok {
			return ErrNilStorageBackend
		}
		return forgetBootstrapRecord(ctx, base, rootKeyPath)
	}
}

// keepBootstrapRecords sets keeper on every tenant barrier the registry holds
// and on each it registers or replaces later. A tenant this node opened before
// there was a keeper is checked now and sealed when its record is refused.
func (r *BarrierRegistry) keepBootstrapRecords(keeper sealhook.BootstrapRecordKeeper) {
	r.unsealedMu.Lock()
	r.recordKeeper = keeper
	var held []*TenantBarrier
	r.tenants.Range(func(_, value any) bool {
		if tb, ok := value.(*TenantBarrier); ok {
			tb.keepBootstrapRecord(keeper)
			held = append(held, tb)
		}
		return true
	})
	r.unsealedMu.Unlock()

	// Sealing runs observers that may use the registry: not under its lock.
	for _, tb := range held {
		tb.barrier.checkOpenBootstrapRecord(context.Background())
	}
}

// keepBootstrapRecord sets the keeper of t's record; a nil keeper keeps none.
func (t *TenantBarrier) keepBootstrapRecord(keeper sealhook.BootstrapRecordKeeper) {
	if keeper == nil {
		t.barrier.records.Store(nil)
		return
	}
	t.barrier.records.Store(&bootstrapRecords{tenantID: t.tenantID, keeper: keeper})
}

// bootstrapRecordPath returns the storage key of the record.
func (b *StorageBarrier) bootstrapRecordPath() string {
	return b.config.RootKeyPath + bootstrapRecordSuffix
}

// bootstrapRecordPendingPath returns the storage key of a re-wrap's record.
func (b *StorageBarrier) bootstrapRecordPendingPath() string {
	return b.config.RootKeyPath + bootstrapRecordPendingSuffix
}

// forgetBootstrapRecord deletes the record beside rootKeyPath, and a pending
// one. A missing record is no error.
func forgetBootstrapRecord(ctx context.Context, base StorageBackend, rootKeyPath string) error {
	for _, suffix := range []string{bootstrapRecordPendingSuffix, bootstrapRecordSuffix} {
		if err := base.Delete(ctx, rootKeyPath+suffix); err != nil && !isSecretNotFound(err) {
			return fmt.Errorf("delete the bootstrap record %q: %w", rootKeyPath+suffix, err)
		}
	}
	return nil
}

// sealedKeyDigest returns the digest that names a sealed root key: SHA-256
// over the fields only a re-wrap changes and, for a Shamir barrier, the
// wrapped root key, each with its length. The fields every unseal, failed
// unseal or epoch rotation rewrites are left out: Epoch, KnownEpochs,
// LoadGeneration, FailedAttempts, LastFailedUnixNano and StateMAC.
func sealedKeyDigest(sealed *SealedRootKey, wrapped []byte) []byte {
	h := sha256.New()
	digestField(h, []byte(sealedKeyDigestLabel))
	digestField(h, []byte(sealed.Strategy))
	digestInt(h, int64(sealed.Version))
	digestField(h, sealed.Salt)
	digestField(h, sealed.Ciphertext)
	digestField(h, sealed.Metadata)
	digestField(h, sealed.Nonce)
	digestField(h, sealed.HardwarePayload)
	digestInt(h, int64(sealed.KDFVersion))
	digestInt(h, int64(sealed.HKDFVersion))
	digestInt(h, int64(sealed.Algorithm))
	digestInt(h, int64(sealed.ShamirThreshold))
	digestInt(h, int64(sealed.ShamirTotal))
	digestField(h, []byte(sealed.CreatedAt.UTC().Format(time.RFC3339Nano)))
	digestField(h, wrapped)
	return h.Sum(nil)
}

// digestField writes v to h after its length. A hash never fails a write.
func digestField(h hash.Hash, v []byte) {
	digestInt(h, int64(len(v)))
	_, _ = h.Write(v)
}

// digestInt writes v to h in a fixed width.
func digestInt(h hash.Hash, v int64) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(v)) //nolint:gosec // the bit pattern is what is hashed
	_, _ = h.Write(n[:])
}

// storedSealedKeyDigest returns the digest of sealed with the wrapped root key
// the store holds beside it when sealed is a Shamir envelope.
func (b *StorageBarrier) storedSealedKeyDigest(ctx context.Context, sealed *SealedRootKey) ([]byte, error) {
	if sealed.Strategy != StrategyShamir {
		return sealedKeyDigest(sealed, nil), nil
	}
	wrapped, err := b.optionalRecord(ctx, b.wrappedKeyPath(DomainUnseal))
	if err != nil {
		return nil, err
	}
	return sealedKeyDigest(sealed, wrapped), nil
}

// optionalRecord returns the value at key in the barrier's own store, nil when
// there is none.
func (b *StorageBarrier) optionalRecord(ctx context.Context, key string) ([]byte, error) {
	value, err := b.base.Get(ctx, key)
	if isSecretNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %q: %w", key, err)
	}
	return value, nil
}

// epochBarrierMAC is RecordMAC for a barrier whose epoch barrier is open and
// which does not serve yet, where RecordMAC still answers ErrSealed.
func (b *StorageBarrier) epochBarrierMAC(ctx context.Context) sealhook.RecordMAC {
	return func(data []byte) ([]byte, error) {
		root, err := b.barrier.RootKey(ctx)
		if err != nil {
			return nil, err
		}
		defer secure.Wipe(root)
		return recordMAC(root, data)
	}
}

// rootKeyMAC is RecordMAC under a root key held in protected memory.
func rootKeyMAC(root *secure.Buffer) sealhook.RecordMAC {
	return func(data []byte) ([]byte, error) {
		var mac []byte
		err := root.WithBytes(func(rk []byte) error {
			var merr error
			mac, merr = recordMAC(rk, data)
			return merr
		})
		return mac, err
	}
}

// recordInitialKey writes the record of the root key an initialization has
// just stored. The caller holds rootKeyRewrap and has not let the barrier
// serve. A Shamir key has no record yet: wrapping it for its holders writes
// that one (putWrappedRootKey). A no-encryption barrier has none at all. For
// both, a record an interrupted removal of an earlier key left is deleted.
func (b *StorageBarrier) recordInitialKey(ctx context.Context, sealed *SealedRootKey) error {
	records := b.records.Load()
	if records == nil {
		return nil
	}
	if sealed.Strategy == StrategyShamir || sealed.Strategy == StrategyNone {
		return forgetBootstrapRecord(ctx, b.base, b.config.RootKeyPath)
	}
	return b.putBootstrapRecord(ctx, records, sealedKeyDigest(sealed, nil))
}

// putBootstrapRecord writes the first record of the key digest names.
func (b *StorageBarrier) putBootstrapRecord(ctx context.Context, records *bootstrapRecords, digest []byte) error {
	record, err := records.keeper.New(ctx, records.tenantID, nil, nil, digest, b.epochBarrierMAC(ctx))
	if err != nil {
		return fmt.Errorf("make the bootstrap record: %w", err)
	}
	if err := b.base.Put(ctx, b.bootstrapRecordPath(), record); err != nil {
		return fmt.Errorf("write the bootstrap record: %w", err)
	}
	return nil
}

// checkBootstrapRecord checks the record against sealed, the root key the
// epoch barrier has just been opened with. The caller holds rootKeyRewrap and
// has not let the barrier serve; on an error it must not.
//
// A key with no record at all gets one: a key this build did not make itself
// (ImportSealedBlob, a restored recovery keyring, a data directory of an
// earlier build) has none until its first unseal here.
//
// A no-encryption barrier keeps no lasting key, so it has no record; one found
// beside it belongs to a key the store no longer holds and is refused.
func (b *StorageBarrier) checkBootstrapRecord(ctx context.Context, sealed *SealedRootKey) error {
	records := b.records.Load()
	if records == nil {
		return nil
	}
	record, err := b.optionalRecord(ctx, b.bootstrapRecordPath())
	if err != nil {
		return err
	}
	pending, err := b.optionalRecord(ctx, b.bootstrapRecordPendingPath())
	if err != nil {
		return err
	}
	if record == nil && sealed.Strategy == StrategyNone {
		return nil
	}
	digest, err := b.storedSealedKeyDigest(ctx, sealed)
	if err != nil {
		return err
	}
	mac := b.epochBarrierMAC(ctx)

	// A pending record that matches is the record of a re-wrap that stored
	// its key and stopped before it finished.
	if pending != nil && records.keeper.Check(records.tenantID, pending, digest, mac) == nil {
		return b.promoteBootstrapRecord(ctx, pending)
	}
	if record == nil && pending == nil {
		if err := b.putBootstrapRecord(ctx, records, digest); err != nil {
			return err
		}
		b.logger.Warn("tenant barrier had no bootstrap record; one was written for the key it opened with",
			slog.String("root_key_path", b.config.RootKeyPath))
		return nil
	}
	if record == nil {
		record = pending
	}
	if err := records.keeper.Check(records.tenantID, record, digest, mac); err != nil {
		return err
	}
	if pending != nil {
		b.dropPendingBootstrapRecord(ctx)
	}
	return nil
}

// refuseOpenedKey closes the epoch barrier again after checkBootstrapRecord
// refused what it opened with, and returns cause.
func (b *StorageBarrier) refuseOpenedKey(strategy StrategyID, cause error) error {
	err := b.barrier.Seal()
	emitAudit(b.config.AuditLogger, "unseal", "barrier", b.config.RootKeyPath,
		"deny", map[string]string{"error": cause.Error(), "strategy": string(strategy)})
	return errors.Join(cause, err)
}

// checkOpenBootstrapRecord checks the record of a barrier that was opened
// before it had a keeper, and seals the barrier when the record is refused or
// cannot be read. It waits for an unseal in flight, which either had the
// keeper and checked, or has opened the epoch barrier by now.
func (b *StorageBarrier) checkOpenBootstrapRecord(ctx context.Context) {
	err := func() error {
		release := b.lockRootKey()
		defer release()
		if b.barrier.IsSealed() {
			return nil
		}
		sealed, err := b.persistedRootKey(ctx)
		if err != nil || sealed == nil {
			return err
		}
		return b.checkBootstrapRecord(ctx, sealed)
	}()
	if err == nil {
		return
	}
	b.logger.Error("tenant barrier sealed: its bootstrap record was refused",
		slog.String("root_key_path", b.config.RootKeyPath), slog.String("error", err.Error()))
	// The unseal this waited for may not have marked the barrier unsealed
	// yet, and Seal then does nothing: the epoch barrier is closed either way.
	if serr := errors.Join(b.Seal(), b.barrier.Seal()); serr != nil {
		b.logger.Error("sealing the tenant barrier reported an error",
			slog.String("root_key_path", b.config.RootKeyPath), slog.String("error", serr.Error()))
	}
}

// rewrapSealedKey runs write, which stores the root key in the wrapping whose
// digest is digest, and moves the record with it. mac authenticates the new
// record under the key the wrapping holds, and prevMAC the record it replaces
// under the key the barrier had until now. The caller holds rootKeyRewrap.
//
// An error means write failed or did not run. After write, a record that could
// not be moved into place stays pending, which the next unseal settles.
func (b *StorageBarrier) rewrapSealedKey(ctx context.Context, digest []byte, prevMAC, mac sealhook.RecordMAC, write func() error) error {
	records := b.records.Load()
	if records == nil {
		return write()
	}
	prev, err := b.settledBootstrapRecord(ctx, records, prevMAC)
	if err != nil {
		return err
	}
	record, err := records.keeper.New(ctx, records.tenantID, prev, prevMAC, digest, mac)
	if err != nil {
		return fmt.Errorf("make the bootstrap record of a re-wrap: %w", err)
	}
	if err := b.base.Put(ctx, b.bootstrapRecordPendingPath(), record); err != nil {
		return fmt.Errorf("write the bootstrap record of a re-wrap: %w", err)
	}
	// A failed write may have reached the store all the same, so the pending
	// record stays: it is accepted only beside the key it names.
	if err := write(); err != nil {
		return err
	}
	if err := b.promoteBootstrapRecord(ctx, record); err != nil {
		b.logger.Warn("the key was re-wrapped and its bootstrap record is still pending; the next unseal moves it into place",
			slog.String("root_key_path", b.config.RootKeyPath), slog.String("error", err.Error()))
	}
	return nil
}

// settledBootstrapRecord returns the barrier's record, nil when it has none.
// An earlier re-wrap's record that is still pending and names the key in the
// store is moved into place first: the next pending record overwrites it, and
// the store would then hold no record of that key.
func (b *StorageBarrier) settledBootstrapRecord(ctx context.Context, records *bootstrapRecords, mac sealhook.RecordMAC) ([]byte, error) {
	pending, err := b.optionalRecord(ctx, b.bootstrapRecordPendingPath())
	if err != nil {
		return nil, err
	}
	if pending != nil {
		sealed, err := b.persistedRootKey(ctx)
		if err != nil {
			return nil, err
		}
		if sealed != nil {
			digest, err := b.storedSealedKeyDigest(ctx, sealed)
			if err != nil {
				return nil, err
			}
			if records.keeper.Check(records.tenantID, pending, digest, mac) == nil {
				if err := b.promoteBootstrapRecord(ctx, pending); err != nil {
					return nil, err
				}
				return pending, nil
			}
		}
	}
	return b.optionalRecord(ctx, b.bootstrapRecordPath())
}

// adoptBootstrapRecord runs write, which stores target's sealed root key as
// this barrier's own, and moves the record with it. A barrier without a keeper
// (the offline tools open one) cannot make a record, so it deletes the one of
// the key it replaces first: the next unseal under a keeper writes a new one.
//
// The same target can be adopted again after a later step failed: the record
// is the target's already then, and only write runs.
func (b *StorageBarrier) adoptBootstrapRecord(ctx context.Context, target *StorageBarrier, sealed *SealedRootKey, write func() error) error {
	records := b.records.Load()
	if records == nil {
		if err := forgetBootstrapRecord(ctx, b.base, b.config.RootKeyPath); err != nil {
			return err
		}
		return write()
	}
	// A Shamir target's wrapped key is in this barrier's store already.
	digest, err := b.storedSealedKeyDigest(ctx, sealed)
	if err != nil {
		return err
	}
	targetMAC := target.epochBarrierMAC(ctx)
	record, err := b.optionalRecord(ctx, b.bootstrapRecordPath())
	if err != nil {
		return err
	}
	if record != nil && records.keeper.Check(records.tenantID, record, digest, targetMAC) == nil {
		return write()
	}
	return b.rewrapSealedKey(ctx, digest, b.epochBarrierMAC(ctx), targetMAC, write)
}

// promoteBootstrapRecord makes record the barrier's record and drops the
// pending copy.
func (b *StorageBarrier) promoteBootstrapRecord(ctx context.Context, record []byte) error {
	if err := b.base.Put(ctx, b.bootstrapRecordPath(), record); err != nil {
		return fmt.Errorf("write the bootstrap record: %w", err)
	}
	b.dropPendingBootstrapRecord(ctx)
	return nil
}

// dropPendingBootstrapRecord deletes the pending record. One that stays is
// harmless: it is accepted only beside the key it names.
func (b *StorageBarrier) dropPendingBootstrapRecord(ctx context.Context) {
	if err := b.base.Delete(ctx, b.bootstrapRecordPendingPath()); err != nil && !isSecretNotFound(err) {
		b.logger.Warn("could not delete a settled pending bootstrap record",
			slog.String("root_key_path", b.config.RootKeyPath), slog.String("error", err.Error()))
	}
}

// putWrappedRootKey stores rootKey as wrapped for domain. The unseal domain's
// is what opens a Shamir barrier, so its bootstrap record moves with it.
func (b *StorageBarrier) putWrappedRootKey(ctx context.Context, domain QuorumDomain, rootKey *secure.Buffer, wrapped []byte) error {
	write := func() error { return b.base.Put(ctx, b.wrappedKeyPath(domain), wrapped) }
	if domain != DomainUnseal || b.records.Load() == nil {
		return write()
	}
	b.rootKeyRewrap.Lock()
	defer b.rootKeyRewrap.Unlock()
	sealed, err := b.persistedRootKey(ctx)
	if err != nil {
		return err
	}
	if sealed == nil {
		return ErrNotInitialized
	}
	mac := rootKeyMAC(rootKey)
	return b.rewrapSealedKey(ctx, sealedKeyDigest(sealed, wrapped), mac, mac, write)
}
