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

package service

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

func perEngineStores(t *testing.T) map[string]storage.Storage {
	t.Helper()
	pdb, err := pebble.New(&pebble.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	fdb, err := file.New(t.TempDir())
	require.NoError(t, err)
	odb, err := objstore.New("local", map[string]string{"path": t.TempDir()})
	require.NoError(t, err)
	stores := map[string]storage.Storage{
		"memory":   memory.NewStorage(),
		"pebble":   pdb,
		"file":     fdb,
		"objstore": odb,
	}
	t.Cleanup(func() {
		for _, s := range stores {
			_ = s.Close()
		}
	})
	return stores
}

func TestPerDatabaseKV_EveryEngine_CompareAndSwapOneWinner(t *testing.T) {
	ctx := context.Background()
	for name, store := range perEngineStores(t) {
		t.Run(name, func(t *testing.T) {
			kv := NewNamedBackendKVService("mydb", database.NewStandaloneBackend(store))
			require.NoError(t, kv.Put(ctx, "k", []byte("v0")))

			var swapped atomic.Int64
			start := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < 32; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					ok, err := kv.CompareAndSwap(ctx, "k", []byte("v0"), []byte("next-"+strconv.Itoa(i)))
					if err != nil {
						t.Errorf("CompareAndSwap: %v", err)
						return
					}
					if ok {
						swapped.Add(1)
					}
				}(i)
			}
			close(start)
			wg.Wait()
			require.Equal(t, int64(1), swapped.Load())
		})
	}
}

func TestPerDatabaseKV_EveryEngine_LosingSwapIsFalseNotError(t *testing.T) {
	ctx := context.Background()
	for name, store := range perEngineStores(t) {
		t.Run(name, func(t *testing.T) {
			kv := NewNamedBackendKVService("mydb", database.NewStandaloneBackend(store))
			ok, err := kv.CompareAndSwap(ctx, "absent", []byte("a"), []byte("b"))
			require.NoError(t, err)
			require.False(t, ok)
			_, err = kv.Get(ctx, "absent")
			var notFound *KeyNotFoundError
			require.ErrorAs(t, err, &notFound, "a swap must not create an absent key")

			require.NoError(t, kv.Put(ctx, "k", []byte("a")))
			ok, err = kv.CompareAndSwap(ctx, "k", []byte("x"), []byte("b"))
			require.NoError(t, err)
			require.False(t, ok)
			got, err := kv.Get(ctx, "k")
			require.NoError(t, err)
			require.Equal(t, "a", string(got))
		})
	}
}
