//go:build qrdb_vector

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

package hnsw

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestL2SIMDAllRemainderCases checks L2SIMD against L2 with and without a remainder after the 4-wide chunks.
func TestL2SIMDAllRemainderCases(t *testing.T) {
	// Test with 1 dimension (no chunks, only remainder)
	t.Run("1 dimension", func(t *testing.T) {
		a := []float32{1}
		b := []float32{2}
		dist := L2SIMD(a, b)
		expected := L2(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 2 dimensions
	t.Run("2 dimensions", func(t *testing.T) {
		a := []float32{1, 2}
		b := []float32{2, 3}
		dist := L2SIMD(a, b)
		expected := L2(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 3 dimensions
	t.Run("3 dimensions", func(t *testing.T) {
		a := []float32{1, 2, 3}
		b := []float32{2, 3, 4}
		dist := L2SIMD(a, b)
		expected := L2(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 8 dimensions (2 chunks, no remainder)
	t.Run("8 dimensions", func(t *testing.T) {
		a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
		b := []float32{2, 3, 4, 5, 6, 7, 8, 9}
		dist := L2SIMD(a, b)
		expected := L2(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 9 dimensions (2 chunks + 1 remainder)
	t.Run("9 dimensions", func(t *testing.T) {
		a := []float32{1, 2, 3, 4, 5, 6, 7, 8, 9}
		b := []float32{2, 3, 4, 5, 6, 7, 8, 9, 10}
		dist := L2SIMD(a, b)
		expected := L2(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})
}

// TestCosineSIMDAllRemainderCases checks CosineSIMD against Cosine with and without a remainder after the 4-wide chunks.
func TestCosineSIMDAllRemainderCases(t *testing.T) {
	// Test with 1 dimension
	t.Run("1 dimension", func(t *testing.T) {
		a := []float32{1}
		b := []float32{2}
		dist := CosineSIMD(a, b)
		expected := Cosine(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 2 dimensions
	t.Run("2 dimensions", func(t *testing.T) {
		a := []float32{1, 2}
		b := []float32{2, 3}
		dist := CosineSIMD(a, b)
		expected := Cosine(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 3 dimensions
	t.Run("3 dimensions", func(t *testing.T) {
		a := []float32{1, 2, 3}
		b := []float32{2, 3, 4}
		dist := CosineSIMD(a, b)
		expected := Cosine(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 8 dimensions (2 chunks)
	t.Run("8 dimensions", func(t *testing.T) {
		a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
		b := []float32{2, 3, 4, 5, 6, 7, 8, 9}
		dist := CosineSIMD(a, b)
		expected := Cosine(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})

	// Test with 9 dimensions (2 chunks + 1 remainder)
	t.Run("9 dimensions", func(t *testing.T) {
		a := []float32{1, 2, 3, 4, 5, 6, 7, 8, 9}
		b := []float32{2, 3, 4, 5, 6, 7, 8, 9, 10}
		dist := CosineSIMD(a, b)
		expected := Cosine(a, b)
		assert.InDelta(t, expected, dist, 1e-6)
	})
}

// TestL2SIMD_DifferentLengths tests L2SIMD with different length vectors.
func TestL2SIMD_DifferentLengths(t *testing.T) {
	a := []float32{1, 2, 3}
	b := []float32{1, 2}

	dist := L2SIMD(a, b)
	if dist < 1e30 {
		t.Errorf("expected max distance for different lengths, got %f", dist)
	}
}

// TestCosineSIMD_DifferentLengths tests CosineSIMD with different length vectors.
func TestCosineSIMD_DifferentLengths(t *testing.T) {
	a := []float32{1, 2, 3}
	b := []float32{1, 2}

	dist := CosineSIMD(a, b)
	if dist < 1e30 {
		t.Errorf("expected max distance for different lengths, got %f", dist)
	}
}

// TestCosineSIMD_ZeroVectors tests CosineSIMD with zero vectors.
func TestCosineSIMD_ZeroVectors(t *testing.T) {
	a := []float32{0, 0, 0, 0, 0}
	b := []float32{1, 2, 3, 4, 5}

	dist := CosineSIMD(a, b)
	if dist != 1.0 {
		t.Errorf("expected 1.0 for zero vector, got %f", dist)
	}
}

// TestL2SIMDZeroDimensions tests L2SIMD with exactly 0 dimensions (edge case)
func TestL2SIMDZeroDimensions(t *testing.T) {
	a := []float32{}
	b := []float32{}

	dist := L2SIMD(a, b)
	assert.Equal(t, float32(0), dist)
}

// TestCosineSIMDZeroDimensions tests CosineSIMD with exactly 0 dimensions
func TestCosineSIMDZeroDimensions(t *testing.T) {
	a := []float32{}
	b := []float32{}

	dist := CosineSIMD(a, b)
	// Should return 1.0 for zero vectors (maximum distance)
	assert.Equal(t, float32(1.0), dist)
}
