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

package dek

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// revisionStore keeps every value written to a key, as a store with revisions
// does. An erasing swap drops the earlier ones; while eraseErr is set it
// fails, having swapped the record first when afterSwap is.
type revisionStore struct {
	*kvstore.MemoryKVStore
	revisions map[string][][]byte
	erased    []string
	eraseErr  error
	afterSwap bool
}

func (s *revisionStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	stored, err := s.MemoryKVStore.PutIfAbsent(ctx, key, value)
	if stored {
		s.revisions[key] = append(s.revisions[key], bytes.Clone(value))
	}
	return stored, err
}

func (s *revisionStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	swapped, err := s.MemoryKVStore.CompareAndSwap(ctx, key, expected, next)
	if swapped {
		s.revisions[key] = append(s.revisions[key], bytes.Clone(next))
	}
	return swapped, err
}

func (s *revisionStore) SwapErasingHistory(ctx context.Context, key string, expected, next []byte) (bool, error) {
	s.erased = append(s.erased, key)
	if s.eraseErr != nil && !s.afterSwap {
		return false, s.eraseErr
	}
	swapped, err := s.CompareAndSwap(ctx, key, expected, next)
	if s.eraseErr != nil {
		return false, s.eraseErr
	}
	if swapped {
		s.revisions[key] = s.revisions[key][len(s.revisions[key])-1:]
	}
	return swapped, err
}

func newRevisionKeyring(t *testing.T, wrap func(*revisionStore) kvstore.KVStore) (*Keyring, *revisionStore) {
	t.Helper()
	store := &revisionStore{MemoryKVStore: kvstore.NewMemoryKVStore(), revisions: map[string][][]byte{}}
	k, err := NewKeyring(fixedResolver{wrap(store)}, WithKeyWrapRegistry(testKeyWrapRegistry()))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	return k, store
}

func withEraser(s *revisionStore) kvstore.KVStore { return s }

// withoutEraser hides the erasing swap, as a store that has none.
func withoutEraser(s *revisionStore) kvstore.KVStore {
	return struct{ kvstore.AtomicKVStore }{s}
}

// mustRotatedKey creates keyName and rotates it, so its record has two
// revisions.
func mustRotatedKey(t *testing.T, k *Keyring, keyName string) {
	t.Helper()
	mustCreateKey(t, k, "acme", keyName)
	if _, err := k.RotateKey(context.Background(), "acme", keyName); err != nil {
		t.Fatalf("RotateKey(%s): %v", keyName, err)
	}
}

func TestDestroyKeyErasesTheHistoryOfThatRecordOnly(t *testing.T) {
	k, store := newRevisionKeyring(t, withEraser)
	ctx := context.Background()
	mustRotatedKey(t, k, "orders")
	mustRotatedKey(t, k, "invoices")
	for range 2 {
		if _, err := k.Rotate(ctx, "acme"); err != nil {
			t.Fatalf("Rotate: %v", err)
		}
	}
	defaults := len(store.revisions[recordKey("")])
	if defaults < 2 {
		t.Fatalf("the default keyring has %d revisions, want at least 2", defaults)
	}
	if len(store.erased) != 0 {
		t.Fatalf("create and rotate erased %q", store.erased)
	}

	if _, err := k.DestroyKey(ctx, "acme", "orders"); err != nil {
		t.Fatalf("DestroyKey: %v", err)
	}
	if len(store.erased) != 1 || store.erased[0] != recordKey("orders") {
		t.Fatalf("the destroy erased %q, want the record of orders", store.erased)
	}
	if got := len(store.revisions[recordKey("orders")]); got != 1 {
		t.Fatalf("the destroyed record has %d revisions, want the tombstone alone", got)
	}
	if got := len(store.revisions[recordKey("invoices")]); got != 2 {
		t.Fatalf("another key's record has %d revisions, want 2", got)
	}
	if got := len(store.revisions[recordKey("")]); got != defaults {
		t.Fatalf("the default keyring has %d revisions, want %d", got, defaults)
	}
}

// A destroy whose removal fails is reported whether or not its write landed,
// and a repeat finishes it.
func TestDestroyKeyReportsAFailedErasureAndARepeatFinishesIt(t *testing.T) {
	for name, afterSwap := range map[string]bool{"nothing written": false, "answer lost after the write": true} {
		t.Run(name, func(t *testing.T) {
			k, store := newRevisionKeyring(t, withEraser)
			ctx := context.Background()
			mustRotatedKey(t, k, "orders")
			boom := errors.New("quorum lost")
			store.eraseErr, store.afterSwap = boom, afterSwap

			st, err := k.DestroyKey(ctx, "acme", "orders")
			if !errors.Is(err, boom) || !errors.As(err, new(*StoreError)) || st != nil {
				t.Fatalf("DestroyKey = %+v, %v; want no status and a StoreError wrapping the store's", st, err)
			}
			before, err := k.KeyStatus(ctx, "acme", "orders")
			if err != nil || (before.DestroyedAt != nil) != afterSwap {
				t.Fatalf("KeyStatus after the failure = %+v, %v; want destroyed = %v", before, err, afterSwap)
			}

			store.eraseErr = nil
			after, err := k.DestroyKey(ctx, "acme", "orders")
			if err != nil || after.DestroyedAt == nil {
				t.Fatalf("repeated DestroyKey = %+v, %v", after, err)
			}
			if afterSwap && !after.DestroyedAt.Equal(*before.DestroyedAt) {
				t.Fatalf("the repeat moved the destroy time from %v to %v", before.DestroyedAt, after.DestroyedAt)
			}
			if got := len(store.revisions[recordKey("orders")]); got != 1 {
				t.Fatalf("%d revisions are left after the repeat, want 1", got)
			}
		})
	}
}

// A store that cannot erase now -- for want of the capability, or until every
// member of the cluster has it -- refuses the destroy and the key still works.
func TestDestroyKeyIsRefusedWhenTheStoreCannotErase(t *testing.T) {
	inactive := &feature.NotActiveError{Feature: "key-history-erase", ShardID: 1}
	for name, tc := range map[string]struct {
		wrap func(*revisionStore) kvstore.KVStore
		err  error
		want error
	}{
		"no capability":    {wrap: withoutEraser, want: kvstore.ErrHistoryEraseUnsupported},
		"feature inactive": {wrap: withEraser, err: inactive, want: inactive},
	} {
		t.Run(name, func(t *testing.T) {
			k, store := newRevisionKeyring(t, tc.wrap)
			store.eraseErr = tc.err
			ctx := context.Background()
			mustRotatedKey(t, k, "orders")
			sealed := mustEncryptKey(t, k, "acme", "orders", []byte("data"), nil)
			raw, err := store.Get(ctx, recordKey("orders"))
			if err != nil {
				t.Fatalf("Get: %v", err)
			}

			if _, err := k.DestroyKey(ctx, "acme", "orders"); !errors.Is(err, tc.want) {
				t.Fatalf("DestroyKey err = %v, want %v", err, tc.want)
			}
			if got, err := store.Get(ctx, recordKey("orders")); err != nil || !bytes.Equal(got, raw) {
				t.Fatalf("the refused destroy changed the record: %v", err)
			}
			if got := len(store.revisions[recordKey("orders")]); got != 2 {
				t.Fatalf("the record has %d revisions, want 2", got)
			}
			if opened, err := k.DecryptKey(ctx, "acme", "orders", sealed.Ciphertext, nil); err != nil || string(opened.Plaintext) != "data" {
				t.Fatalf("DecryptKey after a refused destroy = %+v, %v", opened, err)
			}
		})
	}
}
