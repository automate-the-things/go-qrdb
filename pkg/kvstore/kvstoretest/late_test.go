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

package kvstoretest_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// newLatePebble returns a LateStore over a real engine on disk.
func newLatePebble(t *testing.T) *kvstoretest.LateStore {
	t.Helper()
	engine, err := pebblestore.New(pebblestore.DefaultConfig(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	inner, ok := seal.NewStorageAdapter(engine).(*seal.StorageAdapter)
	require.True(t, ok)
	return kvstoretest.NewLateStore(inner)
}

// lateWrites is one call of each write the store has, on the key "k", with
// what the store holds under "k" when it applies to a store where "k" is
// "old" ("" for absent).
var lateWrites = []struct {
	name    string
	absent  bool // "k" must be absent for it to apply
	leaves  string
	perform func(ctx context.Context, s *kvstoretest.LateStore) (bool, error)
}{
	{"Put", false, "new", func(ctx context.Context, s *kvstoretest.LateStore) (bool, error) {
		err := s.Put(ctx, "k", []byte("new"))
		return err == nil, err
	}},
	{"Delete", false, "", func(ctx context.Context, s *kvstoretest.LateStore) (bool, error) {
		err := s.Delete(ctx, "k")
		return err == nil, err
	}},
	{"PutIfAbsent", true, "new", func(ctx context.Context, s *kvstoretest.LateStore) (bool, error) {
		return s.PutIfAbsent(ctx, "k", []byte("new"))
	}},
	{"CompareAndSwap", false, "new", func(ctx context.Context, s *kvstoretest.LateStore) (bool, error) {
		return s.CompareAndSwap(ctx, "k", []byte("old"), []byte("new"))
	}},
	{"CompareAndDelete", false, "", func(ctx context.Context, s *kvstoretest.LateStore) (bool, error) {
		return s.CompareAndDelete(ctx, "k", []byte("old"))
	}},
	{"PutAllIfUnchanged", false, "new", func(ctx context.Context, s *kvstoretest.LateStore) (bool, error) {
		return s.PutAllIfUnchanged(ctx, "k", []byte("old"), []kvstore.KV{{Key: "k", Value: []byte("new")}})
	}},
	{"PutAllIfAllUnchanged", false, "new", func(ctx context.Context, s *kvstoretest.LateStore) (bool, error) {
		return s.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{{Key: "k", Value: []byte("old")}},
			[]kvstore.KV{{Key: "k", Value: []byte("new")}})
	}},
}

// stored returns what the store holds under "k", "" when it is absent.
func stored(t *testing.T, s *kvstoretest.LateStore) string {
	t.Helper()
	v, err := s.Get(context.Background(), "k")
	if errors.Is(err, seal.ErrSecretNotFound) {
		return ""
	}
	require.NoError(t, err)
	return string(v)
}

func TestLateStore_ForwardsWhenNotHolding(t *testing.T) {
	for _, w := range lateWrites {
		t.Run(w.name, func(t *testing.T) {
			s := newLatePebble(t)
			if !w.absent {
				require.NoError(t, s.Put(context.Background(), "k", []byte("old")))
			}
			applied, err := w.perform(context.Background(), s)
			require.NoError(t, err)
			assert.True(t, applied)
			assert.Equal(t, w.leaves, stored(t, s))
			assert.Empty(t, s.Release())
		})
	}
}

// A caller that gives up is answered with its own context error, and the
// write lands afterwards all the same.
func TestLateStore_CancelledWriteLandsOnRelease(t *testing.T) {
	for _, w := range lateWrites {
		t.Run(w.name, func(t *testing.T) {
			s := newLatePebble(t)
			before := ""
			if !w.absent {
				before = "old"
				require.NoError(t, s.Put(context.Background(), "k", []byte("old")))
			}
			held := s.Hold()
			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				<-held
				cancel()
			}()

			applied, err := w.perform(ctx, s)
			require.ErrorIs(t, err, context.Canceled)
			assert.False(t, applied)
			assert.Equal(t, before, stored(t, s), "a held write reached the store")

			assert.Equal(t, []kvstoretest.LateOutcome{{Applied: true}}, s.Release())
			assert.Equal(t, w.leaves, stored(t, s))
		})
	}
}

// A caller that still waits gets the store's own answer, and the writes land
// in the order they arrived.
func TestLateStore_WaitingCallerGetsTheAnswer(t *testing.T) {
	s := newLatePebble(t)
	held := s.Hold()
	assert.Equal(t, held, s.Hold(), "a second Hold started another hold")
	type answer struct {
		applied bool
		err     error
	}
	answers := make(chan answer, 1)
	go func() {
		applied, err := s.PutIfAbsent(context.Background(), "k", []byte("first"))
		answers <- answer{applied, err}
	}()
	<-held
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := s.PutIfAbsent(gone, "k", []byte("second"))
	require.ErrorIs(t, err, context.Canceled)

	assert.Equal(t, []kvstoretest.LateOutcome{{Applied: true}, {}}, s.Release())
	assert.Equal(t, answer{applied: true}, <-answers)
	assert.Equal(t, "first", stored(t, s))
}
