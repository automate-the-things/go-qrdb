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

package storage

// ReadWriter is the point-lookup, point-write view of a store that Exclusive
// hands to its callback: exactly what a guarded write (compare, then write)
// needs, and nothing that could take the exclusion a second time.
type ReadWriter interface {
	// Get retrieves a value by key. Returns nil, nil when key does not exist.
	Get(key []byte) ([]byte, error)

	// Set stores a key-value pair.
	Set(key, value []byte) error

	// Delete removes a key.
	Delete(key []byte) error
}

// Exclusive is optionally implemented by a backend whose data may be open in
// more than one process at once, and which can therefore exclude every other
// writer -- in this process and in the others -- for the duration of a
// read-check-write. A caller that makes a guarded write indivisible type-asserts
// for it:
//
//	if x, ok := stg.(storage.Exclusive); ok { err = x.Exclusive(fn) }
//
// and falls back to its own in-process mutex when the backend is not shared. It
// is deliberately not part of Storage: an in-memory or single-owner backend has
// nothing to add, and an in-process mutex is the whole of its atomicity.
type Exclusive interface {
	// Exclusive runs fn while holding the backend's exclusive write lock. Every
	// other writer on the same data blocks until fn returns, whichever process
	// it is in, so a value fn reads cannot change before fn writes. The
	// ReadWriter passed to fn is valid only for the duration of the call and
	// must not be retained; calling the backend's own Set, Delete or Batch from
	// inside fn would wait on the lock fn already holds, so fn writes through
	// the ReadWriter instead. The lock is released on every return path,
	// including when fn returns an error or panics.
	Exclusive(fn func(ReadWriter) error) error
}
