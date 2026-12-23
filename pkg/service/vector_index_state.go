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

import "strconv"

// VectorIndexWarmingError reports that a namespace's in-memory ANN index is
// not yet ready to answer a similarity search: still replaying its mutation
// log or rebuilding from records after open, or discarded and rebuilding
// after an index error recovered rather than failing the committed entry
// (docs/vectors/engineering.md "Open"). It is retryable: a caller that waits
// and searches again gets an answer once the namespace finishes warming.
// Get, list, and metadata search do not return this -- they read the
// replicated store directly and work immediately, independent of the
// in-memory index's state.
type VectorIndexWarmingError struct {
	Namespace string
}

// Error returns a human-readable description.
func (e *VectorIndexWarmingError) Error() string {
	return "vector: namespace " + strconv.Quote(e.Namespace) + " index is warming, retry"
}

// IsRetryable reports that this condition resolves on its own; a caller may
// retry the same request without changing it.
func (e *VectorIndexWarmingError) IsRetryable() bool { return true }

// VectorSearchQuery is an engine.Lookup query for the k nearest neighbours
// of Query in Namespace's in-memory ANN index. It answers
// *vector.NamespaceNotFoundError when the namespace does not exist, and
// *VectorIndexWarmingError when the namespace exists but its index is not
// yet ready.
type VectorSearchQuery struct {
	Namespace string
	Query     []float32
	K         int
}

// VectorSearchHit is one ranked result of a VectorSearchQuery.
type VectorSearchHit struct {
	ID       uint64
	Distance float32
}
