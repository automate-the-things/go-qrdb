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

package replica

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// StateKeyPrefix is the reserved replica-store keyspace for the replica's
// own state: DefaultEpochKey and DefaultPositionKey live under it. A Shipper
// never ships a key into it, whatever its prefixes, so a source's state (a
// promoted primary's epoch, say) never becomes the replica's.
const StateKeyPrefix = "\x00replica/"

// DefaultEpochKey is the store key holding a fence's epoch when none is
// configured. It is under StateKeyPrefix and, like DefaultPositionKey,
// sorts before any database key.
const DefaultEpochKey = StateKeyPrefix + "epoch"

// ErrFenced is matched (errors.Is) by every FenceError: a write, a ship or a
// promote refused because of its fencing epoch.
var ErrFenced = errors.New("qrdb/replica: fenced")

// FenceError reports an operation refused by a fence: Epoch is the epoch the
// operation carried, Current the fence's epoch when it was refused.
type FenceError struct {
	Op      string
	Epoch   int64
	Current int64
}

func (e *FenceError) Error() string {
	return fmt.Sprintf("qrdb/replica: %s at epoch %d refused: fenced at epoch %d", e.Op, e.Epoch, e.Current)
}

// Is makes errors.Is(err, ErrFenced) true for a FenceError.
func (e *FenceError) Is(target error) bool { return target == ErrFenced }

// Fence is a fencing epoch kept durably in a store. The epoch only rises
// (Raise); a write carrying an older epoch is refused (Check, Writer). A write
// admitted by the fence completes before a Raise takes effect, so a write is
// either wholly before the raise or refused.
//
// On a database that has been replaced by a promoted replica, raising the
// fence to the promotion's epoch makes the old writers' writes fail with a
// FenceError. The Shipper keeps a Fence on its replica store: Promote raises it.
type Fence struct {
	store kvstore.KVStore
	key   string

	// mu is held for reading by every write the fence admits, for writing
	// by a raise. epoch is stored with mu held for writing and can be read
	// without it.
	mu    sync.RWMutex
	epoch atomic.Int64
}

// OpenFence reads the epoch stored under key in store (DefaultEpochKey when
// key is empty); a store without one is at epoch 0.
func OpenFence(ctx context.Context, store kvstore.KVStore, key string) (*Fence, error) {
	if store == nil {
		return nil, errors.New("qrdb/replica: fence store is required")
	}
	if key == "" {
		key = DefaultEpochKey
	}
	raw, err := store.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("qrdb/replica: read epoch: %w", err)
	}
	f := &Fence{store: store, key: key}
	if raw != nil {
		epoch, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil || epoch < 0 {
			return nil, fmt.Errorf("qrdb/replica: corrupt epoch %q", raw)
		}
		f.epoch.Store(epoch)
	}
	return f, nil
}

// Epoch is the fence's current epoch.
func (f *Fence) Epoch() int64 {
	return f.epoch.Load()
}

// Raise moves the fence to epoch, durably, once every write already admitted
// has finished. An epoch not above the current one is refused.
func (f *Fence) Raise(ctx context.Context, epoch int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.raiseLocked(ctx, "raise", epoch, f.epoch.Load())
}

// raiseLocked stores epoch as the fence's epoch unless it is not above floor
// (nor above the current epoch). f.mu is held for writing.
func (f *Fence) raiseLocked(ctx context.Context, op string, epoch, floor int64) error {
	if cur := f.epoch.Load(); floor < cur {
		floor = cur
	}
	if epoch <= floor {
		return &FenceError{Op: op, Epoch: epoch, Current: floor}
	}
	if err := f.store.Put(ctx, f.key, []byte(strconv.FormatInt(epoch, 10))); err != nil {
		return fmt.Errorf("qrdb/replica: persist epoch %d: %w", epoch, err)
	}
	f.epoch.Store(epoch)
	return nil
}

// Check returns a FenceError when epoch is older than the fence's.
func (f *Fence) Check(epoch int64) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.checkLocked("write", epoch)
}

func (f *Fence) checkLocked(op string, epoch int64) error {
	if cur := f.epoch.Load(); epoch < cur {
		return &FenceError{Op: op, Epoch: epoch, Current: cur}
	}
	return nil
}

// Writer is store as written by a writer at epoch: Put and Delete are
// refused with a FenceError once the fence is above epoch. Reads pass through.
func (f *Fence) Writer(store kvstore.KVStore, epoch int64) *FencedStore {
	return &FencedStore{KVStore: store, fence: f, epoch: epoch}
}

// FencedStore is a store whose writes carry a fencing epoch (Fence.Writer).
type FencedStore struct {
	kvstore.KVStore
	fence *Fence
	epoch int64
}

// Put writes key unless the fence is above the store's epoch.
func (s *FencedStore) Put(ctx context.Context, key string, value []byte) error {
	s.fence.mu.RLock()
	defer s.fence.mu.RUnlock()
	if err := s.fence.checkLocked("put", s.epoch); err != nil {
		return err
	}
	return s.KVStore.Put(ctx, key, value)
}

// Delete removes key unless the fence is above the store's epoch.
func (s *FencedStore) Delete(ctx context.Context, key string) error {
	s.fence.mu.RLock()
	defer s.fence.mu.RUnlock()
	if err := s.fence.checkLocked("delete", s.epoch); err != nil {
		return err
	}
	return s.KVStore.Delete(ctx, key)
}
