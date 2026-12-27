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

package objstore

import (
	"bytes"
	"context"
	"sort"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	"github.com/jeremyhahn/go-objstore/pkg/memory"
	"github.com/stretchr/testify/require"
)

// deleteFaultStore fails Delete with deleteErr, or reports a missing object
// for the keys in vanish (deleted by another caller between list and delete).
type deleteFaultStore struct {
	objcommon.Storage
	listErr, deleteErr error
	vanish             map[string]bool
	extraKeys          []string
}

func (s *deleteFaultStore) ListWithContext(ctx context.Context, prefix string) ([]string, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	keys, err := s.Storage.ListWithContext(ctx, prefix)
	return append(keys, s.extraKeys...), err
}

func (s *deleteFaultStore) DeleteWithContext(ctx context.Context, key string) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	if s.vanish[key] {
		return objcommon.ErrKeyNotFound
	}
	return s.Storage.DeleteWithContext(ctx, key)
}

func putKeys(t *testing.T, store objcommon.Storage, keys ...string) {
	t.Helper()
	for _, k := range keys {
		require.NoError(t, store.PutWithContext(context.Background(), k, bytes.NewReader([]byte("v-"+k))))
	}
}

func listAll(t *testing.T, store objcommon.Storage) []string {
	t.Helper()
	keys, err := store.ListWithContext(context.Background(), "")
	require.NoError(t, err)
	sort.Strings(keys)
	return keys
}

func TestDeletePrefix_RemovesOnlyThePrefix(t *testing.T) {
	store := memory.New()
	putKeys(t, store, "db-a/1", "db-a/2", "db-a/sub/3", "db-ab/1", "db-b/1", "lsm/1", formatMarkerName)

	n, err := DeletePrefix(context.Background(), store, "db-a")
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, []string{"db-ab/1", "db-b/1", "lsm/1", formatMarkerName}, sortedCopy(listAll(t, store)))
}

func TestDeletePrefix_EmptyPrefixRefused(t *testing.T) {
	store := memory.New()
	putKeys(t, store, "db-a/1", "lsm/1")

	for _, prefix := range []string{"", "/db-a", "db\x00a"} {
		n, err := DeletePrefix(context.Background(), store, prefix)
		var invalid *InvalidRemoteError
		require.ErrorAs(t, err, &invalid, "prefix %q", prefix)
		require.Zero(t, n)
	}
	_, err := DeletePrefix(context.Background(), nil, "db-a")
	var invalid *InvalidRemoteError
	require.ErrorAs(t, err, &invalid)
	require.Equal(t, []string{"db-a/1", "lsm/1"}, listAll(t, store))
}

func TestDeletePrefix_ListErrorReturned(t *testing.T) {
	store := &deleteFaultStore{Storage: memory.New(), listErr: errTestFault}
	putKeys(t, store.Storage, "db-a/1")

	n, err := DeletePrefix(context.Background(), store, "db-a")
	require.ErrorIs(t, err, errTestFault)
	require.Zero(t, n)
	require.Equal(t, []string{"db-a/1"}, listAll(t, store.Storage))
}

func TestDeletePrefix_DeleteErrorReturned(t *testing.T) {
	store := &deleteFaultStore{Storage: memory.New(), deleteErr: errTestFault}
	putKeys(t, store.Storage, "db-a/1", "db-a/2")

	n, err := DeletePrefix(context.Background(), store, "db-a")
	require.ErrorIs(t, err, errTestFault)
	require.Zero(t, n)
	require.Len(t, listAll(t, store.Storage), 2)

	// The retry, once the provider recovers, finishes the job.
	store.deleteErr = nil
	n, err = DeletePrefix(context.Background(), store, "db-a")
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Empty(t, listAll(t, store.Storage))
}

func TestDeletePrefix_Idempotent(t *testing.T) {
	store := &deleteFaultStore{Storage: memory.New(), vanish: map[string]bool{"db-a/2": true}}
	putKeys(t, store.Storage, "db-a/1", "db-a/2", "db-b/1")
	// A loose provider match lists a key outside the prefix: left alone.
	store.extraKeys = []string{"db-b/1"}

	n, err := DeletePrefix(context.Background(), store, "db-a")
	require.NoError(t, err)
	require.Equal(t, 1, n)

	store.vanish = nil
	store.extraKeys = nil
	n, err = DeletePrefix(context.Background(), store, "db-a")
	require.NoError(t, err)
	require.Equal(t, 1, n, "the object the first pass saw vanish is still there in the backing store")

	n, err = DeletePrefix(context.Background(), store, "db-a")
	require.NoError(t, err)
	require.Zero(t, n)
	require.Equal(t, []string{"db-b/1"}, listAll(t, store.Storage))
}

func TestDeletePrefix_CanceledContext(t *testing.T) {
	store := memory.New()
	putKeys(t, store, "db-a/1")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := DeletePrefix(ctx, store, "db-a")
	require.ErrorIs(t, err, context.Canceled)
}

func sortedCopy(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}
