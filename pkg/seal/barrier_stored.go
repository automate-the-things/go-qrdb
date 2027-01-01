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

import "context"

// ScanStored calls fn with every record under prefix as the base backend
// stores it: the barrier's ciphertext, not decrypted. A backup pins a
// consistent copy of a store this way inside its write fence and decrypts
// the copy with Decrypt once the fence is released, so the fence never
// waits on a decryption (#1777). fn must copy a value it keeps, and a copy is
// outside the backend: RetireUnreferencedEpochs needs a source that names its
// epoch for as long as the copy is to be decrypted. An error fn returns ends the scan and is returned. A sealed barrier is refused with
// ErrSealed.
func (b *StorageBarrier) ScanStored(ctx context.Context, prefix string, fn func(key string, stored []byte) error) error {
	if b.state.Load() != stateUnsealed {
		return ErrSealed
	}
	return b.base.Scan(ctx, prefix, fn)
}

// ScanStored calls fn with every record under prefix still encrypted under
// the tenant's key; see StorageBarrier.ScanStored.
func (t *TenantBarrier) ScanStored(ctx context.Context, prefix string, fn func(key string, stored []byte) error) error {
	return t.barrier.ScanStored(ctx, prefix, fn)
}

// Decrypt opens a record ScanStored returned, under the tenant's key.
func (t *TenantBarrier) Decrypt(stored []byte) ([]byte, error) {
	return t.barrier.Decrypt(stored)
}
