// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package vector

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestUpsertVector_NilVector tests upserting nil vector
func TestUpsertVector_NilVector(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	err := storage.UpsertVector(ctx, ns, nil)
	assert.Equal(t, ErrInvalidVector, err)
}

// TestGetVector_InvalidID tests getting vector with invalid ID
func TestGetVector_InvalidID(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	_, err := storage.GetVector(ctx, ns, 0)
	assert.Equal(t, ErrInvalidID, err)
}

// TestDeleteVector_InvalidID tests deleting vector with invalid ID
func TestDeleteVector_InvalidID(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	err := storage.DeleteVector(ctx, ns, 0)
	assert.Equal(t, ErrInvalidID, err)
}

// TestBatchUpsertVectors_EmptyBatch tests batch upsert with empty slice
func TestBatchUpsertVectors_EmptyBatch(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	err := storage.BatchUpsertVectors(ctx, ns, []*VectorValue{})
	assert.Equal(t, ErrEmptyBatch, err)
}

// TestBatchDeleteVectors_EmptyBatch tests batch delete with empty slice
func TestBatchDeleteVectors_EmptyBatch(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	err := storage.BatchDeleteVectors(ctx, ns, []uint64{})
	assert.Equal(t, ErrEmptyBatch, err)
}

// TestDeleteVector_NonexistentVector tests deleting a vector that doesn't exist
func TestDeleteVector_NonexistentVector(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	err := storage.DeleteVector(ctx, ns, 999)
	assert.Equal(t, ErrVectorNotFound, err)
}

// TestDeleteNamespace_NonexistentNamespace tests deleting non-existent namespace
func TestDeleteNamespace_NonexistentNamespace(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	err := storage.DeleteNamespace(ctx, "nonexistent")
	assert.Equal(t, ErrNamespaceNotFound, err)
}

// TestNextID_NonexistentNamespace tests ID allocation for non-existent namespace
func TestNextID_NonexistentNamespace(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	_, err := storage.NextID("nonexistent")
	assert.Equal(t, ErrNamespaceNotFound, err)
}

// TestBatchAllocateIDs_InvalidCount tests batch ID allocation with invalid count
func TestBatchAllocateIDs_InvalidCount(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	ctx := context.Background()
	ns := "vectors"
	nsInfo := &NamespaceInfo{
		Name:      ns,
		Dimension: 128,
		CreatedAt: time.Now().Unix(),
	}
	require.NoError(t, storage.CreateNamespace(ctx, nsInfo))

	// Test with zero count
	_, err := storage.BatchAllocateIDs(ns, 0)
	assert.Equal(t, ErrInvalidID, err)

	// Test with negative count
	_, err = storage.BatchAllocateIDs(ns, -1)
	assert.Equal(t, ErrInvalidID, err)
}

// TestBatchAllocateIDs_NonexistentNamespace tests batch ID allocation for non-existent namespace
func TestBatchAllocateIDs_NonexistentNamespace(t *testing.T) {
	storage, cleanup := setupStorage(t)
	defer cleanup()

	_, err := storage.BatchAllocateIDs("nonexistent", 5)
	assert.Equal(t, ErrNamespaceNotFound, err)
}
