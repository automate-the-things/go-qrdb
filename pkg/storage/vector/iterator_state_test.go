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
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector/schema"
)

// TestNewVectorIterator_NilInner verifies iterator with nil inner returns false on Next.
func TestNewVectorIterator_NilInner(t *testing.T) {
	it := &vectorIterator{
		iter: nil,
		err:  errors.New("synthetic error"),
	}
	if it.Next() {
		t.Error("Next should return false when err != nil")
	}
	_, err := it.Value()
	if err == nil {
		t.Error("Value should return error when err != nil")
	}
}

// TestNewMetadataIterator_NilInner verifies metadata iterator with nil inner returns false on Next.
func TestNewMetadataIterator_NilInner(t *testing.T) {
	it := &metadataIterator{
		iter: nil,
		err:  errors.New("synthetic error"),
	}
	if it.Next() {
		t.Error("Next should return false when err != nil")
	}
	_, err := it.Value()
	if err == nil {
		t.Error("Value should return error when err != nil")
	}
}

// TestVectorIterator_WithStoredErr verifies the full behavior of a vectorIterator
// constructed with a stored error (the error-path constructor branch).
// This directly tests the constructed value returned by the error branch of newVectorIterator.
func TestVectorIterator_WithStoredErr(t *testing.T) {
	sentinel := errors.New("iterator construction failed")
	it := &vectorIterator{iter: nil, err: sentinel}

	// Next must return false.
	if it.Next() {
		t.Error("Next should return false for iterator with stored err")
	}
	// Err must return the stored error.
	if got := it.Err(); !errors.Is(got, sentinel) {
		t.Errorf("Err = %v, want %v", got, sentinel)
	}
	// Key must return zero values.
	ns, id, ver := it.Key()
	if ns != "" || id != 0 || ver != 0 {
		t.Errorf("Key = (%q, %d, %d), want zero values", ns, id, ver)
	}
}

// TestMetadataIterator_WithStoredErr verifies the full behavior of a metadataIterator
// constructed with a stored error (the error-path constructor branch).
func TestMetadataIterator_WithStoredErr(t *testing.T) {
	sentinel := errors.New("metadata iterator construction failed")
	it := &metadataIterator{iter: nil, err: sentinel}

	// Next must return false.
	if it.Next() {
		t.Error("Next should return false for metadata iterator with stored err")
	}
	// Err must return the stored error.
	if got := it.Err(); !errors.Is(got, sentinel) {
		t.Errorf("Err = %v, want %v", got, sentinel)
	}
	// Key must return zero values.
	ns, id, ver := it.Key()
	if ns != "" || id != 0 || ver != 0 {
		t.Errorf("Key = (%q, %d, %d), want zero values", ns, id, ver)
	}
}

// TestVectorIterator_Close_NilInner verifies Close is a no-op for nil inner iterator.
func TestVectorIterator_Close_NilInner(t *testing.T) {
	it := &vectorIterator{iter: nil}
	if err := it.Close(); err != nil {
		t.Errorf("Close with nil inner: %v", err)
	}
}

// TestMetadataIterator_Close_NilInner verifies Close is a no-op for nil inner iterator.
func TestMetadataIterator_Close_NilInner(t *testing.T) {
	it := &metadataIterator{iter: nil}
	if err := it.Close(); err != nil {
		t.Errorf("Close with nil inner: %v", err)
	}
}

// TestVectorIterator_Err_NoIter verifies Err returns nil for nil inner with no err.
func TestVectorIterator_Err_NoIter(t *testing.T) {
	it := &vectorIterator{iter: nil}
	if err := it.Err(); err != nil {
		t.Errorf("Err with nil inner and no err: %v", err)
	}
}

// TestMetadataIterator_Err_NoIter verifies Err returns nil for nil inner with no err.
func TestMetadataIterator_Err_NoIter(t *testing.T) {
	it := &metadataIterator{iter: nil}
	if err := it.Err(); err != nil {
		t.Errorf("Err with nil inner and no err: %v", err)
	}
}

// TestVectorIterator_Value_NilCurrent verifies Value returns ErrVectorNotFound when current is nil.
func TestVectorIterator_Value_NilCurrent(t *testing.T) {
	it := &vectorIterator{iter: nil}
	_, err := it.Value()
	if !errors.Is(err, ErrVectorNotFound) {
		t.Fatalf("expected ErrVectorNotFound, got %v", err)
	}
}

// TestMetadataIterator_Value_NilCurrent verifies Value returns ErrVectorNotFound when current is nil.
func TestMetadataIterator_Value_NilCurrent(t *testing.T) {
	it := &metadataIterator{iter: nil}
	_, err := it.Value()
	if !errors.Is(err, ErrVectorNotFound) {
		t.Fatalf("expected ErrVectorNotFound, got %v", err)
	}
}

// TestVectorIterator_CloseWithError tests iterator cleanup on error path
func TestVectorIterator_CloseWithError(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Create iterator with valid prefix
	prefix := schema.EncodeNamespacePrefix("test_ns")
	iter := newVectorIterator(db, prefix)

	// Close should succeed even with no data
	err = iter.Close()
	assert.NoError(t, err)
}

// TestVectorIterator_ErrWithNoIterator tests Err() when iterator is nil
func TestVectorIterator_ErrWithNoIterator(t *testing.T) {
	iter := &vectorIterator{
		iter: nil,
		err:  nil,
	}

	err := iter.Err()
	assert.NoError(t, err)
}

// TestVectorIterator_NextAfterError tests Next() after an error has occurred
func TestVectorIterator_NextAfterError(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	namespace := "test_ns"
	// Insert invalid data
	key := schema.EncodeVectorKey(namespace, 1, 1)
	err = db.Set(key, []byte{0xFF, 0xFF, 0xFF}, pebble.NoSync)
	require.NoError(t, err)

	prefix := schema.EncodeNamespacePrefix(namespace)
	iter := newVectorIterator(db, prefix)
	defer func() { _ = iter.Close() }()

	// First Next should fail and set error
	hasNext := iter.Next()
	assert.False(t, hasNext)
	assert.Error(t, iter.Err())

	// Second Next should return false immediately due to error
	hasNext = iter.Next()
	assert.False(t, hasNext)
}

// TestVectorIterator_ValueWithError tests Value() when error is set
func TestVectorIterator_ValueWithError(t *testing.T) {
	iter := &vectorIterator{
		iter: nil,
		err:  ErrVectorNotFound,
	}

	vec, err := iter.Value()
	assert.Error(t, err)
	assert.Nil(t, vec)
	assert.Equal(t, ErrVectorNotFound, err)
}

// TestMetadataIterator_CloseWithNilIterator tests Close() with nil iterator
func TestMetadataIterator_CloseWithNilIterator(t *testing.T) {
	iter := &metadataIterator{
		iter: nil,
	}

	err := iter.Close()
	assert.NoError(t, err)
}

// TestMetadataIterator_ErrWithNoIterator tests Err() when iterator is nil
func TestMetadataIterator_ErrWithNoIterator(t *testing.T) {
	iter := &metadataIterator{
		iter: nil,
		err:  nil,
	}

	err := iter.Err()
	assert.NoError(t, err)
}

// TestMetadataIterator_NextAfterError tests Next() after an error
func TestMetadataIterator_NextAfterError(t *testing.T) {
	tmpDir := t.TempDir()

	db, err := pebble.Open(tmpDir, &pebble.Options{})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Insert metadata with no corresponding vector
	namespace := "test_ns"
	metaKey := schema.EncodeMetadataKey(namespace, "field", "value", 1, 1)
	err = db.Set(metaKey, []byte{}, pebble.NoSync)
	require.NoError(t, err)

	prefix := schema.EncodeMetadataKeyPrefix(namespace, "field", "value")
	iter := newMetadataIterator(db, prefix)
	defer func() { _ = iter.Close() }()

	// First Next should fail
	hasNext := iter.Next()
	assert.False(t, hasNext)
	assert.Error(t, iter.Err())

	// Second Next should return false immediately
	hasNext = iter.Next()
	assert.False(t, hasNext)
}

// TestMetadataIterator_ValueWithError tests Value() with error set
func TestMetadataIterator_ValueWithError(t *testing.T) {
	iter := &metadataIterator{
		iter: nil,
		err:  ErrVectorNotFound,
	}

	vec, err := iter.Value()
	assert.Error(t, err)
	assert.Nil(t, vec)
	assert.Equal(t, ErrVectorNotFound, err)
}

// TestIterator_ErrorCreation tests iterator creation with errors
func TestIterator_ErrorCreation(t *testing.T) {
	t.Run("VectorIterator_WithEmptyDB", func(t *testing.T) {
		tmpDir := t.TempDir()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		prefix := schema.EncodeNamespacePrefix("empty")
		iter := newVectorIterator(db, prefix)
		defer func() { _ = iter.Close() }()

		// Should handle empty database
		result := iter.Next()
		assert.False(t, result)
		assert.NoError(t, iter.Err())
	})

	t.Run("MetadataIterator_WithEmptyDB", func(t *testing.T) {
		tmpDir := t.TempDir()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		prefix := schema.EncodeMetadataKeyPrefix("empty", "field", "value")
		iter := newMetadataIterator(db, prefix)
		defer func() { _ = iter.Close() }()

		// Should handle empty database
		result := iter.Next()
		assert.False(t, result)
		assert.NoError(t, iter.Err())
	})
}

// TestIterator_NextStopsAfterLastItem tests that Next returns the only item, then false
func TestIterator_NextStopsAfterLastItem(t *testing.T) {
	t.Run("VectorIterator_SingleItem", func(t *testing.T) {
		tmpDir := t.TempDir()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		// Insert single item
		vec := &schema.VectorValue{
			ID:        1,
			Embedding: []float32{0.1},
			Metadata:  map[string]string{},
			Version:   1,
		}
		key := schema.EncodeVectorKey("test", 1, 1)
		value, err := schema.EncodeVectorValue(vec)
		require.NoError(t, err)
		require.NoError(t, db.Set(key, value, pebble.NoSync))

		prefix := schema.EncodeNamespacePrefix("test")
		iter := newVectorIterator(db, prefix)
		defer func() { _ = iter.Close() }()

		// First Next should succeed
		result := iter.Next()
		assert.True(t, result)

		v, err := iter.Value()
		assert.NoError(t, err)
		assert.NotNil(t, v)

		// Second Next should return false (no more items)
		result = iter.Next()
		assert.False(t, result)
	})

	t.Run("MetadataIterator_SingleItem", func(t *testing.T) {
		tmpDir := t.TempDir()

		db, err := pebble.Open(tmpDir, &pebble.Options{})
		require.NoError(t, err)
		defer func() { _ = db.Close() }()

		ns := "test"
		field := "category"
		value := "tech"

		// Insert vector and metadata
		vec := &schema.VectorValue{
			ID:        1,
			Embedding: []float32{0.1},
			Metadata: map[string]string{
				field: value,
			},
			Version: 1,
		}

		vectorKey := schema.EncodeVectorKey(ns, 1, 1)
		vectorValue, err := schema.EncodeVectorValue(vec)
		require.NoError(t, err)
		require.NoError(t, db.Set(vectorKey, vectorValue, pebble.NoSync))

		metaKey := schema.EncodeMetadataKey(ns, field, value, 1, 1)
		require.NoError(t, db.Set(metaKey, []byte{}, pebble.NoSync))

		prefix := schema.EncodeMetadataKeyPrefix(ns, field, value)
		iter := newMetadataIterator(db, prefix)
		defer func() { _ = iter.Close() }()

		// First Next should succeed
		result := iter.Next()
		assert.True(t, result)

		v, err := iter.Value()
		assert.NoError(t, err)
		assert.NotNil(t, v)

		// Second Next should return false
		result = iter.Next()
		assert.False(t, result)
	})
}
