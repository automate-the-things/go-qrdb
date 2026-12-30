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
// MemoryKVStore does not have the method: it keeps one value a key, so
// SwapErasingHistory runs CompareAndSwap on it.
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

// SwapErasingHistory calls store's HistoryEraser. A MemoryKVStore, or a type
// that embeds one, keeps no earlier revision, so CompareAndSwap is the whole
// step there. Any other store without the capability is refused with
// ErrHistoryEraseUnsupported and nothing is written.
func SwapErasingHistory(ctx context.Context, store any, key string, expected, next []byte) (swapped bool, err error) {
	switch st := store.(type) {
	case HistoryEraser:
		return st.SwapErasingHistory(ctx, key, expected, next)
	case oneValueStore:
		return st.CompareAndSwap(ctx, key, expected, next)
	default:
		return false, ErrHistoryEraseUnsupported
	}
}

// oneValueStore is a store that keeps one value a key: the value a write
// replaces is gone with the write.
type oneValueStore interface {
	AtomicKVStore
	keepsOneValue()
}

var _ oneValueStore = (*MemoryKVStore)(nil)

// keepsOneValue marks the store as a oneValueStore.
func (s *MemoryKVStore) keepsOneValue() {}

// SwapErasingHistory confines the key as every other operation does and
// forwards to the inner store, or returns ErrHistoryEraseUnsupported when that
// has no HistoryEraser.
func (s *namespacedKVStore) SwapErasingHistory(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return SwapErasingHistory(ctx, s.inner, s.route(key), expected, next)
}
