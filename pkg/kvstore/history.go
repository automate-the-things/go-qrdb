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
