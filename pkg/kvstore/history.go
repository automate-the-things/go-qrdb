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

package kvstore

import "context"

// HistoryEraser is the optional capability of a store to replace one record
// and remove every earlier revision of it in one step. Call SwapErasingHistory
// rather than asserting for it: a wrapper always has the method and answers
// ErrHistoryEraseUnsupported when the store it wraps has none.
//
// A store that keeps no revisions implements it as CompareAndSwap: the value
// it replaces is gone with the write.
type HistoryEraser interface {
	// SwapErasingHistory is AtomicKVStore.CompareAndSwap that also removes
	// every revision of key before the one it writes, with their change-log
	// entries. Both commit together or neither does. swapped=false with a nil
	// error means nothing was written and nothing was removed. A read of key
	// at a removed revision is refused as compacted, never answered as absent.
	//
	// key must be the record of one named data key; a replicated store refuses
	// every other key when it applies the command. Snapshots and backups taken
	// before the call keep the earlier revisions.
	SwapErasingHistory(ctx context.Context, key string, expected, next []byte) (swapped bool, err error)
}

// SwapErasingHistory calls store's HistoryEraser, or returns
// ErrHistoryEraseUnsupported, having written nothing, when it has none.
func SwapErasingHistory(ctx context.Context, store any, key string, expected, next []byte) (swapped bool, err error) {
	eraser, ok := store.(HistoryEraser)
	if !ok {
		return false, ErrHistoryEraseUnsupported
	}
	return eraser.SwapErasingHistory(ctx, key, expected, next)
}

// SwapErasingHistory is CompareAndSwap: this store keeps one value a key, so
// the replaced one is gone with the write.
func (s *MemoryKVStore) SwapErasingHistory(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return s.CompareAndSwap(ctx, key, expected, next)
}

// SwapErasingHistory confines the key as every other operation does and
// forwards to the inner store, or returns ErrHistoryEraseUnsupported when that
// has no HistoryEraser.
func (s *namespacedKVStore) SwapErasingHistory(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return SwapErasingHistory(ctx, s.inner, s.route(key), expected, next)
}
