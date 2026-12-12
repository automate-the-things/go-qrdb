package seal

import "context"

// ScanStored calls fn with every record under prefix as the base backend
// stores it: the barrier's ciphertext, not decrypted. A backup pins a
// consistent copy of a store this way inside its write fence and decrypts
// the copy with Decrypt once the fence is released, so the fence never
// waits on a decryption (#1777). fn must copy a value it keeps.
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
