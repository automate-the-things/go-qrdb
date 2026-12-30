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

//go:build qrdb_vector

package hnsw

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
)

// TestRecoveryError_Unwrap tests RecoveryError Unwrap method.
func TestRecoveryError_Unwrap(t *testing.T) {
	innerErr := errors.New("inner error")
	recErr := &RecoveryError{
		Op:  "test_op",
		Err: innerErr,
	}

	unwrapped := recErr.Unwrap()
	if unwrapped != innerErr {
		t.Errorf("expected inner error, got %v", unwrapped)
	}

	if !errors.Is(recErr, innerErr) {
		t.Error("expected errors.Is to return true for inner error")
	}
}

// TestRecoveryError_Error_Format tests RecoveryError Error method format.
func TestRecoveryError_Error_Format(t *testing.T) {
	innerErr := errors.New("inner error")
	recErr := &RecoveryError{
		Op:  "load",
		Err: innerErr,
	}

	errMsg := recErr.Error()
	if errMsg != "recovery.load: inner error" {
		t.Errorf("unexpected error message: %s", errMsg)
	}
}

// TestParseDistanceMetric_AllCases tests parseDistanceMetric with various inputs.
// TestIndexAdapter_GetStats_NonNil tests GetStats returns non-nil for empty index.
func TestIndexAdapter_GetStats_NonNil(t *testing.T) {
	// Create a minimal index
	config := DefaultConfig()
	config.M = 4
	config.MMax = 8
	config.EfConstruction = 16
	index, err := NewHNSWIndex(config)
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	adapter := NewIndexAdapter(index)

	// GetStats on empty index should not panic
	stats := adapter.GetStats()
	if stats == nil {
		t.Error("expected non-nil stats even for empty index")
	}
}

// TestHNSWIndex_GetConfig_ReturnsCopy tests GetConfig returns a copy.
func TestHNSWIndex_GetConfig_ReturnsCopy(t *testing.T) {
	// Create an index with normal config
	config := DefaultConfig()
	config.M = 4
	config.MMax = 8
	idx, err := NewHNSWIndex(config)
	if err != nil {
		t.Fatalf("failed to create index: %v", err)
	}

	// Get config - should return a copy
	retrievedConfig := idx.GetConfig()
	if retrievedConfig == nil {
		t.Fatal("expected non-nil config")
	}

	// Verify it's a copy (modifying it shouldn't affect original)
	retrievedConfig.M = 999
	originalConfig := idx.GetConfig()
	if originalConfig.M == 999 {
		t.Error("GetConfig should return a copy, not the original")
	}
}

// TestIndexFactory_CreateIndex_AllMetrics tests IndexFactory with different metrics.
func TestIndexFactory_CreateIndex_AllMetrics(t *testing.T) {
	factory := NewIndexFactory()

	tests := []struct {
		name   string
		metric string
		want   DistanceMetric
	}{
		{"cosine", "cosine", CosineDistance},
		{"l2", "l2", L2Distance},
		{"dot_product", "dot_product", DotProductDistance},
		{"default", "", L2Distance},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := &interfaces.HNSWConfig{
				M:              8,
				MMax:           16,
				EfConstruction: 100,
				EfSearch:       50,
				DistanceMetric: tt.metric,
			}

			idx, err := factory.CreateIndex(config)
			if err != nil {
				t.Fatalf("failed to create index: %v", err)
			}
			adapter, ok := idx.(*IndexAdapter)
			if !ok {
				t.Fatalf("expected *IndexAdapter, got %T", idx)
			}
			if got := adapter.index.GetConfig().DistanceMetric; got != tt.want {
				t.Errorf("expected metric %v, got %v", tt.want, got)
			}
		})
	}
}
