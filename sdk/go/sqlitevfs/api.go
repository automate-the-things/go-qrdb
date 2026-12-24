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

package sqlitevfs

import (
	pkgvfs "github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	modernc "github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs/moderncvfs"
)

// The page store and its options, as the SDK's surface: a client opens a
// database with NewStore over the Backend NewBackend returns.
type (
	// Backend is the MVCC store a Store keeps its pages in.
	Backend = pkgvfs.Backend
	// Store is one SQLite database's page store.
	Store = pkgvfs.Store
	// Option configures a Store.
	Option = pkgvfs.Option
	// WriterLock is the lock a single-writer Store holds while it writes.
	WriterLock = pkgvfs.WriterLock
	// Opener opens the Store of the database a VFS qrdb URI names.
	Opener = modernc.Opener
)

// ErrInvalidOption reports an option or URI parameter the store refuses.
var ErrInvalidOption = pkgvfs.ErrInvalidOption

// The VFS name, its concurrency URI parameter and the database/sql driver
// name that opens databases through it.
const (
	VFSName          = modernc.VFSName
	ConcurrencyParam = modernc.ConcurrencyParam
	DriverName       = modernc.DriverName
)

// NewStore opens database db's page store over b.
func NewStore(b Backend, db string, opts ...Option) (*Store, error) {
	return pkgvfs.NewStore(b, db, opts...)
}

// WithOptimistic makes the Store's commits check their reads instead of
// holding a writer lock.
func WithOptimistic() Option { return pkgvfs.WithOptimistic() }

// WithWriterLock makes the Store hold w while it writes.
func WithWriterLock(w WriterLock) Option { return pkgvfs.WithWriterLock(w) }

// WithStageThreshold sets the dirty-page bytes above which a commit is
// staged and published in one revision.
func WithStageThreshold(bytes int) Option { return pkgvfs.WithStageThreshold(bytes) }

// ValidateDatabaseName refuses a database name the page store cannot key.
func ValidateDatabaseName(db string) error { return pkgvfs.ValidateDatabaseName(db) }

// Register registers VFS qrdb over open with the modernc SQLite driver.
func Register(open Opener) error { return modernc.Register(open) }
