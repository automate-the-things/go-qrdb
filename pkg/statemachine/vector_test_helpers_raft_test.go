//go:build raft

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

package statemachine

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// setupTestNamespace creates a namespace in the state machine with a pre-configured HNSW index.
// This is used by tests that need to bypass the normal Update flow.
func setupTestNamespace(vsm *VectorStateMachine, name string, dimension uint32, mockHNSW *MockHNSWIndex) {
	vsm.namespaces[name] = &NamespaceState{
		Name:      name,
		Dimension: dimension,
	}
	// Also register the HNSW index for this namespace
	vsm.indexesMu.Lock()
	vsm.hnswIndexes[name] = mockHNSW
	vsm.indexesMu.Unlock()
}

// createTestNamespaceInStorage is a helper function for creating test vector storage.
func createTestNamespaceInStorage(adapter *MockStorageAdapter, name string, dimension uint32) error {
	vecStorage := adapter.VectorStorage()
	return vecStorage.CreateNamespace(context.Background(), &vector.NamespaceInfo{
		Name:      name,
		Dimension: dimension,
	})
}
