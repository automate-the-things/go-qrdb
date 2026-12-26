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

package sdk

import (
	"errors"
	"testing"
)

// TestNewKVStoreAdapter verifies that a valid construction returns a working
// KVStore that delegates to the supplied transport clients.
// TestNewKVStoreAdapterNilInputs verifies typed errors for nil dependencies.
func TestNewKVStoreAdapterNilInputs(t *testing.T) {
	t.Run("nil kv client", func(t *testing.T) {
		store, err := NewKVStoreAdapter(nil, &mockTransportIndex{})
		if store != nil {
			t.Error("expected nil store")
		}
		var nilKV *NilKVClientError
		if !errors.As(err, &nilKV) {
			t.Fatalf("expected *NilKVClientError, got %T: %v", err, err)
		}
		if err.Error() == "" {
			t.Error("error message is empty")
		}
	})

	t.Run("nil index client", func(t *testing.T) {
		store, err := NewKVStoreAdapter(&mockTransportKV{}, nil)
		if store != nil {
			t.Error("expected nil store")
		}
		var nilIdx *NilIndexClientError
		if !errors.As(err, &nilIdx) {
			t.Fatalf("expected *NilIndexClientError, got %T: %v", err, err)
		}
		if err.Error() == "" {
			t.Error("error message is empty")
		}
	})
}
