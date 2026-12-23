// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package seal

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync"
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
	// The unseal this precedes rotates past sealed.Epoch before anything is
	// encrypted, so every epoch up to it belongs to an earlier process.
	b.retireBelow.CompareAndSwap(0, sealed.Epoch+1)
}

// EpochSource reports every key epoch that one place outside a barrier's
// backend still needs, by calling needed once or more for each. An error means
// the place could not be read in full, and no epoch may be retired.
type EpochSource func(ctx context.Context, needed func(epoch uint64)) error

// RetireUnreferencedEpochs releases and purges the epochs that neither the
// barrier's own backend nor any of sources still needs, and returns how many
// it purged. sources must between them cover everything stored under this
// barrier outside its backend: a place left out loses its data. Any error from
// a source, or from the backend, retires nothing.
//
// Only the epochs the persisted root key named at this barrier's first unseal
// are considered. Whatever this instance encrypts is under a later epoch, so a ciphertext produced but not yet stored while the
// sources are read is never at risk. An epoch rotated out since then waits for
// the next restart. A barrier that was initialized rather than unsealed, or
// reopened beside a live one, has no epoch to retire.
func (b *StorageBarrier) RetireUnreferencedEpochs(ctx context.Context, sources ...EpochSource) (int, error) {
	below := b.retireBelow.Load()
	if below == 0 || b.reopenedFrom != 0 || b.barrier.CurrentEpoch() < below {
		return 0, nil
	}
	// A purge below epoch 0 drops nothing, and refuses for a barrier that is
	// sealed, superseded or in hardware mode before any pin is released.
	if _, err := b.barrier.PurgeEpochsBefore(ctx, 0); err != nil {
		return 0, fmt.Errorf("retire epochs: %w", err)
	}

	var candidates []uint64
	b.epochPins.Range(func(key, _ any) bool {
		if epoch, ok := key.(uint64); ok && epoch < below {
			candidates = append(candidates, epoch)
		}
		return true
	})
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
	defer mu.Unlock()
	for _, epoch := range candidates {
		if _, inUse := needed[epoch]; inUse {
			continue
		}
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

// backendEpochs reports the epoch in the header of every value the backend
// holds. A value that is not ciphertext, such as the root-key blob, reports a
// meaningless number, which at worst keeps an epoch longer than needed.
func (b *StorageBarrier) backendEpochs(ctx context.Context, needed func(uint64)) error {
	return b.base.Scan(ctx, "", func(_ string, value []byte) error {
		if epoch, ok := CiphertextEpoch(value); ok {
			needed(epoch)
		}
		return nil
	})
}

// CiphertextEpoch reads the key epoch a barrier ciphertext was sealed under
// from its header, without the key. It returns false for a value too short to
// carry one.
func CiphertextEpoch(ciphertext []byte) (uint64, bool) {
	if len(ciphertext) < epochHeaderSize {
		return 0, false
	}
	return binary.BigEndian.Uint64(ciphertext), true
}

// epochHeaderSize is the big-endian key epoch that opens every ciphertext the
// EpochBarrier writes.
const epochHeaderSize = 8

// encrypt seals plaintext under the current epoch and pins that epoch in the
// same step. It is the only way this type produces ciphertext, so no value it
// writes can outlive the DEK that opens it.
func (b *StorageBarrier) encrypt(plaintext []byte) ([]byte, error) {
	ciphertext, epoch, err := b.barrier.EncryptWithEpochPinned(nil, plaintext)
	if err != nil {
		return nil, err
	}
	b.keepOnePin(epoch)
	return ciphertext, nil
}

// keepOnePin settles a pin just taken on epoch. The first pin of an epoch is
// kept. Any later one is released, which leaves exactly one pin per epoch no
// matter how many writes sealed under it.
func (b *StorageBarrier) keepOnePin(epoch uint64) {
	if _, held := b.epochPins.LoadOrStore(epoch, struct{}{}); held {
		b.barrier.DeregisterInFlightEpoch(epoch)
	}
}
