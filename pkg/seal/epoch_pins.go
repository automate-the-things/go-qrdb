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
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/internal/epochheader"
)

// Epoch pins: why a StorageBarrier never lets an epoch it wrote under be
// purged.
//
// A StorageBarrier's EpochBarrier is also a Raft host's WAL barrier: the
// system barrier backs the system host, and an isolated tenant's barrier backs
// that tenant's host. go-quicraft retires old epochs on its own schedule. After
// a snapshot it computes a purge floor from the epochs its WAL and snapshots
// still reference, and PurgeEpochsBefore drops every DEK below that floor,
// persisting the shortened KnownEpochs list first so the purge outlives a
// restart.
//
// That floor knows nothing of the ciphertext this type writes. A value stored
// with Put, or a tenant root key wrapped by SystemBarrierStrategy through
// Encrypt, lives under the epoch that was current when it was written and is
// read back for the life of the barrier. Each unseal rotates the epoch, so
// after one restart and one snapshot the floor passes that epoch, the purge
// drops its DEK, and the record can never be decrypted again. The first
// failure seen was an isolated tenant whose root key, wrapped by the system
// barrier at epoch 1, stopped decrypting after a full-cluster restart: the
// tenant barrier stayed sealed and the tenant's home group never started on
// that node.
//
// The fix keeps every such epoch out of the purge's reach through go-quicraft's
// in-flight pin, the mechanism the purge already honours for snapshots in
// transit:
//
//   - every encrypt this type performs pins the epoch it sealed under, in the
//     same step as the seal (EncryptWithEpochPinned), so no Rotate followed by
//     a purge can land between the two;
//   - every unseal pins each epoch the persisted root-key blob still knows,
//     before the EpochBarrier is unsealed and so before any purge can run
//     against it. A record written in an earlier process has no in-memory pin
//     left, and its epoch is not recorded anywhere except in the ciphertext,
//     so every surviving epoch is presumed to hold one.
//
// On its own that means an epoch this barrier has written under or known about
// is never retired, so KnownEpochs grows by one per rotation (every unseal
// rotates). RetireUnreferencedEpochs is the one way a pin is given back: its
// caller names every epoch still referenced outside this barrier's backend,
// and only the epochs nothing names are released and purged. A barrier nobody
// calls it for, the system barrier among them, keeps every epoch.
//
// Pins live in the EpochBarrier's in-flight table. Seal does not clear that
// table, so epochPins records which epochs this StorageBarrier already holds
// one pin for.
//
// A scan of the stores cannot see a ciphertext on its way to one. Two records
// cover that window. Whoever encrypts through the EpochBarrier itself (the WAL,
// a snapshot) holds a pin of its own until the record is stored.
// unstoredEpochs counts, by epoch, the ciphertexts this type has produced and
// does not know to be stored. Neither is cleared by a seal, so a write held in
// the backend across a seal and an unseal still counts.

// pinEpochs holds one in-flight pin on each epoch until
// RetireUnreferencedEpochs proves the epoch unused.
// An epoch already pinned by this barrier is left as it is. The new pin is
// taken before the set is consulted, so the count never drops to zero while a
// concurrent pin of the same epoch settles.
func (b *StorageBarrier) pinEpochs(epochs ...uint64) {
	for _, epoch := range epochs {
		b.barrier.RegisterInFlightEpoch(epoch)
		b.keepOnePin(epoch)
	}
}

// pinKnownEpochs pins the current epoch and every known epoch a persisted
// root-key blob names. It runs before the EpochBarrier is unsealed so that no
// purge can run first.
func (b *StorageBarrier) pinKnownEpochs(sealed *SealedRootKey) {
	if sealed.Epoch != 0 {
		b.pinEpochs(sealed.Epoch)
	}
	b.pinEpochs(sealed.KnownEpochs...)
}

// unstoredEpochs counts, by epoch, the ciphertexts handed out whose arrival in
// a store is not known.
type unstoredEpochs struct {
	mu     sync.Mutex
	counts map[uint64]int
}

func (u *unstoredEpochs) add(epoch uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.counts == nil {
		u.counts = make(map[uint64]int)
	}
	u.counts[epoch]++
}

func (u *unstoredEpochs) done(epoch uint64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.counts[epoch]--; u.counts[epoch] <= 0 {
		delete(u.counts, epoch)
	}
}

func (u *unstoredEpochs) has(epoch uint64) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.counts[epoch] > 0
}

// EpochSource reports every key epoch that one place outside a barrier's
// backend still needs, by calling needed once or more for each. An error means
// the place could not be read in full, and no epoch may be retired.
type EpochSource func(ctx context.Context, needed func(epoch uint64)) error

// RetireUnreferencedEpochs releases and purges the epochs that neither the
// barrier's own backend nor any of sources still needs, and returns how many
// it purged. sources must between them cover everything stored under this
// barrier outside its backend: a place left out loses its data. Any error from
// a source, or from the backend, retires nothing. After a failed purge the
// epochs stay known, and the next call considers them again.
//
// Every epoch before the current one is considered, except one that a
// ciphertext not known to be stored may be under, which is logged:
//   - a write of this barrier that its backend has not answered;
//   - a write the backend answered with an error, which may still have been
//     applied, and a ciphertext Encrypt returned to its caller. Such an epoch
//     waits for the next restart. The header of an encrypted file is not among
//     them: it counts as stored once it is written;
//   - a record pinned in flight by whoever encrypted it through EpochBarrier.
//     An encryption there that takes no pin is not seen.
//
// This is settled before any place is read. Nothing new can be sealed under an
// epoch that is no longer current, so whatever lands afterwards was counted.
// A barrier reopened beside a live one, and the one it was reopened from,
// retire nothing: neither sees what the other still writes.
//
// One retirement runs at a time, and a second call waits for the first. Reads
// that run while the places are read are waited for before anything is purged:
// they may hold a ciphertext that has since left its place. If one outlasts
// the wait, nothing is retired. Ordinary reads and writes never wait for a
// retirement. See epochRetirement.
func (b *StorageBarrier) RetireUnreferencedEpochs(ctx context.Context, sources ...EpochSource) (int, error) {
	end, err := b.retirement.begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("retire epochs: %w", err)
	}
	defer end()
	if b.reopenedFrom != 0 || b.retirement.reopened() {
		return 0, nil
	}
	// A purge below epoch 0 drops nothing, and refuses for a barrier that is
	// sealed, superseded or in hardware mode before any pin is released.
	if _, err := b.barrier.PurgeEpochsBefore(ctx, 0); err != nil {
		return 0, fmt.Errorf("retire epochs: %w", err)
	}
	below := b.barrier.CurrentEpoch()
	candidates, err := b.settledEpochs(below)
	if err != nil {
		return 0, fmt.Errorf("retire epochs: %w", err)
	}
	if len(candidates) == 0 {
		return 0, nil
	}

	var mu sync.Mutex
	needed := make(map[uint64]struct{})
	need := func(epoch uint64) {
		mu.Lock()
		defer mu.Unlock()
		needed[epoch] = struct{}{}
	}
	for _, source := range append([]EpochSource{b.backendEpochs}, sources...) {
		if err := source(ctx, need); err != nil {
			return 0, fmt.Errorf("retire epochs: read the epochs in use: %w", err)
		}
	}

	mu.Lock()
	unused := slices.DeleteFunc(candidates, func(epoch uint64) bool {
		_, inUse := needed[epoch]
		return inUse
	})
	mu.Unlock()
	if len(unused) == 0 {
		return 0, nil
	}
	ended, err := b.retirement.waitForReads(ctx)
	if err != nil {
		return 0, fmt.Errorf("retire epochs: wait for reads: %w", err)
	}
	if !ended {
		b.logger.Info("key epochs kept: a read that may need them is still running",
			slog.Any("epochs", unused))
		return 0, nil
	}
	return b.purgeUnused(ctx, unused, below)
}

// purgeUnused gives back this barrier's pins on the unused epochs and purges
// them, unless a barrier has been reopened over this one's backend meanwhile.
func (b *StorageBarrier) purgeUnused(ctx context.Context, unused []uint64, below uint64) (int, error) {
	b.retirement.commit.Lock()
	defer b.retirement.commit.Unlock()
	if b.retirement.reopens > 0 {
		return 0, nil
	}
	for _, epoch := range unused {
		if _, held := b.epochPins.LoadAndDelete(epoch); held {
			b.barrier.DeregisterInFlightEpoch(epoch)
		}
	}
	purged, err := b.barrier.PurgeEpochsBefore(ctx, below)
	if err != nil {
		return purged, fmt.Errorf("retire epochs: %w", err)
	}
	return purged, nil
}

// settledEpochs pins every known epoch below the current one, so that a purge
// drops only what RetireUnreferencedEpochs releases, and returns those under
// which every ciphertext is known to be stored. It logs the others.
func (b *StorageBarrier) settledEpochs(below uint64) ([]uint64, error) {
	// Held so that no purge, the WAL's included, can be persisted while a
	// pin of this barrier is lifted: the persister refuses meanwhile.
	b.rootKeyRewrap.Lock()
	defer b.rootKeyRewrap.Unlock()

	sealed := b.barrier.SealedRootKeyData()
	if sealed == nil {
		return nil, nil
	}
	var older []uint64
	for _, epoch := range sealed.KnownEpochs {
		if epoch < below {
			older = append(older, epoch)
		}
	}
	slices.Sort(older)
	b.pinEpochs(older...)

	var settled, waiting []uint64
	for _, epoch := range older {
		inFlight, err := b.pinnedElsewhere(epoch)
		if err != nil {
			return nil, err
		}
		// Read after the pins: encrypt counts a ciphertext before it gives
		// back the pin it was sealed with.
		if inFlight || b.unstored.has(epoch) {
			waiting = append(waiting, epoch)
			continue
		}
		settled = append(settled, epoch)
	}
	if len(waiting) > 0 {
		b.logger.Info("key epochs kept: a write under them is not known to be stored",
			slog.Any("epochs", waiting))
	}
	return settled, nil
}

// pinnedElsewhere reports whether anyone but this barrier holds an in-flight
// pin on epoch. The in-flight table cannot be read, so it lifts this barrier's
// pin and asks for a purge that cannot succeed: with nothing to drop the purge
// returns nil, and otherwise it fails before it drops anything, because its
// context has ended and the persister refuses while the caller holds
// rootKeyRewrap. Every other known epoch below this one is pinned.
func (b *StorageBarrier) pinnedElsewhere(epoch uint64) (bool, error) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	b.barrier.DeregisterInFlightEpoch(epoch)
	defer b.barrier.RegisterInFlightEpoch(epoch)
	_, err := b.barrier.PurgeEpochsBefore(ended, epoch+1)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, context.Canceled), errors.Is(err, ErrRootKeyWriteInProgress):
		return false, nil
	default:
		return false, err
	}
}

// backendEpochs reports the epoch in the header of every value the backend
// holds. A value that is not ciphertext, such as the root-key blob, reports a
// meaningless number, which at worst keeps an epoch longer than needed.
func (b *StorageBarrier) backendEpochs(ctx context.Context, needed func(uint64)) error {
	return b.base.Scan(ctx, "", func(_ string, value []byte) error {
		if epoch, ok := epochheader.Epoch(value); ok {
			needed(epoch)
		}
		return nil
	})
}

// encrypt seals plaintext under the current epoch and pins that epoch in the
// same step. It is the only way this type produces ciphertext, so no value it
// writes can outlive the DEK that opens it. The ciphertext counts as unstored
// until the caller hands the returned epoch to stored.
func (b *StorageBarrier) encrypt(plaintext []byte) ([]byte, uint64, error) {
	ciphertext, epoch, err := b.barrier.EncryptWithEpochPinned(nil, plaintext)
	if err != nil {
		return nil, 0, err
	}
	// Counted before keepOnePin gives the seal's own pin back.
	b.unstored.add(epoch)
	b.keepOnePin(epoch)
	return ciphertext, epoch, nil
}

// encryptUntilStored is Encrypt for a caller that can tell when the ciphertext
// is stored, or never will be. It calls the returned func once, then.
func (b *StorageBarrier) encryptUntilStored(plaintext []byte) ([]byte, func(), error) {
	if b.state.Load() != stateUnsealed {
		return nil, nil, ErrSealed
	}
	ciphertext, epoch, err := b.encrypt(plaintext)
	if err != nil {
		return nil, nil, err
	}
	return ciphertext, func() { b.unstored.done(epoch) }, nil
}

// stored settles the ciphertexts sealed under epochs once the backend has
// answered the write that carried them. After an error the write may still be
// applied, so they go on counting as unstored.
func (b *StorageBarrier) stored(err error, epochs ...uint64) {
	if err != nil {
		return
	}
	for _, epoch := range epochs {
		b.unstored.done(epoch)
	}
}

// keepOnePin settles a pin just taken on epoch. The first pin of an epoch is
// kept. Any later one is released, which leaves exactly one pin per epoch no
// matter how many writes sealed under it.
func (b *StorageBarrier) keepOnePin(epoch uint64) {
	if _, held := b.epochPins.LoadOrStore(epoch, struct{}{}); held {
		b.barrier.DeregisterInFlightEpoch(epoch)
	}
}
