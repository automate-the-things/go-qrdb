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
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ---------------------------------------------------------------------------
// At-rest filesystem encryption
// ---------------------------------------------------------------------------

// AtRestEncryptor wraps a store's filesys.FS with barrier-driven
// AES-256-GCM encryption. A nil or no-op Encryptor preserves plaintext
// operation for tests and non-encrypted deployments.
//
// Obtain one via NewAtRestEncryptor(barrier) and pass it to any store that
// accepts an encryptor option (e.g. vectorstorage.WithEncryptor,
// timeseries.WithEncryptor, or PebbleKVStore options).
type AtRestEncryptor = atrest.Encryptor

// NewAtRestEncryptor returns an Encryptor that uses barrier as the
// key-encryption-key. A nil barrier produces a valid, no-op Encryptor.
func NewAtRestEncryptor(barrier *seal.StorageBarrier) *AtRestEncryptor {
	return atrest.New(barrier)
}
