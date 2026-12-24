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

package vector

import (
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
)

// ---------------------------------------------------------------------------
// PebbleDB vector storage types
// ---------------------------------------------------------------------------

// PebbleVectorStorage is a PebbleDB-backed vector storage engine.
type PebbleVectorStorage = vector.PebbleVectorStorage

// NewPebbleVectorStorage creates a new PebbleDB-backed vector storage.
var NewPebbleVectorStorage = vector.NewPebbleVectorStorage

// VectorStorageOption configures a PebbleVectorStorage instance.
type VectorStorageOption = vector.StorageOption

// VectorStorageWithEncryptor returns a VectorStorageOption that wraps the
// store's filesys.FS with barrier-driven AES-256-GCM encryption. A nil enc or
// an enc whose barrier is nil is a no-op, preserving plaintext operation.
func VectorStorageWithEncryptor(enc *atrest.Encryptor) VectorStorageOption {
	return vector.WithEncryptor(enc)
}

// VectorStorageConfig configures PebbleDB vector storage.
type VectorStorageConfig = vector.Config

// DefaultVectorStorageConfig returns a default configuration for vector storage.
var DefaultVectorStorageConfig = vector.DefaultConfig

// VectorValue holds a single vector with metadata.
type VectorValue = vector.VectorValue

// VectorNamespaceInfo holds metadata about a vector namespace.
type VectorNamespaceInfo = vector.NamespaceInfo

// VectorNamespaceStats holds statistics about a vector namespace.
type VectorNamespaceStats = vector.NamespaceStats

// VectorScanOptions configures vector scan operations.
type VectorScanOptions = vector.ScanOptions

// VectorMetadataFilter describes a metadata filter for vector queries.
type VectorMetadataFilter = vector.MetadataFilter

// VectorFilterOperator defines the comparison operator for metadata filters.
type VectorFilterOperator = vector.FilterOperator

// VectorFilterOperator constants.
const (
	VectorFilterEqual    = vector.FilterEqual
	VectorFilterNotEqual = vector.FilterNotEqual
	VectorFilterIn       = vector.FilterIn
	VectorFilterNotIn    = vector.FilterNotIn
)
