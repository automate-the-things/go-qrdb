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

package moderncvfs

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sync"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

const (
	// VFSName is the name the binding registers: open
	// file:app.db?vfs=qrdb.
	VFSName = "qrdb"

	// ConcurrencyParam is the URI parameter an Opener reads to choose a
	// Store's concurrency mode (for example qrdb_concurrency=optimistic
	// for sqlitevfs.WithOptimistic). The binding passes every URI
	// parameter to the Opener and interprets none of them.
	ConcurrencyParam = "qrdb_concurrency"

	// sectorSize is the xSectorSize answer.
	sectorSize = 4096
)

var (
	// ErrRegistered is returned by Register when VFS qrdb is already
	// registered in the process.
	ErrRegistered = errors.New("moderncvfs: VFS qrdb is already registered")

	errNilOpener    = errors.New("moderncvfs: nil Opener")
	errNoDefaultVFS = errors.New("moderncvfs: SQLite has no default VFS")
)

// Opener returns the page store of the database file name, the path of
// the file: URI, with the URI's query parameters. The binding calls it
// once per open of a main database file; the Store is the connection's
// until it closes the file.
type Opener func(ctx context.Context, name string, params url.Values) (*sqlitevfs.Store, error)

// reg is the process's registration.
var reg struct {
	mu     sync.Mutex
	open   Opener
	osVFS  uintptr
	osOpen uintptr
}

// Register registers VFS qrdb over the page stores open returns. It
// succeeds once per process; a second call returns ErrRegistered.
func Register(open Opener) error {
	if open == nil {
		return errNilOpener
	}
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.open != nil {
		return ErrRegistered
	}
	osVFS, osOpen, err := installVFS()
	if err != nil {
		return err
	}
	reg.open, reg.osVFS, reg.osOpen = open, osVFS, osOpen
	return nil
}

// Unregister removes VFS qrdb, so tests can register again. No
// connection may have a database open on it.
func Unregister() error {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.open == nil {
		return nil
	}
	if err := uninstallVFS(); err != nil {
		return err
	}
	reg.open, reg.osVFS, reg.osOpen = nil, 0, 0
	return nil
}

func osVFSOpen() (osVFS, osOpen uintptr) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	return reg.osVFS, reg.osOpen
}

func resultError(call string, rc int32) error {
	return fmt.Errorf("moderncvfs: %s: SQLite result code %d", call, rc)
}

// fileKind is what an xOpen opens.
type fileKind int

const (
	kindMain    fileKind = iota // the database file, over a Store
	kindJournal                 // its rollback journal, in memory
	kindTemp                    // temporary files, on the OS VFS
	kindRefused                 // super-journals and WAL files
)

func classify(flags int32, anonymous bool) fileKind {
	switch {
	case flags&(sqlite3.SQLITE_OPEN_SUPER_JOURNAL|sqlite3.SQLITE_OPEN_WAL) != 0:
		return kindRefused
	case anonymous:
		return kindTemp
	case flags&sqlite3.SQLITE_OPEN_MAIN_DB != 0:
		return kindMain
	case flags&sqlite3.SQLITE_OPEN_MAIN_JOURNAL != 0:
		return kindJournal
	default:
		return kindTemp
	}
}

func openMain(tls *libc.TLS, name string, params url.Values, flags int32) (vfile, int32) {
	reg.mu.Lock()
	open := reg.open
	reg.mu.Unlock()
	if open == nil {
		return nil, sqlite3.SQLITE_CANTOPEN
	}
	ctx := contextFor(tls)
	s, err := open(ctx, name, params)
	if err != nil || s == nil {
		return nil, sqlite3.SQLITE_CANTOPEN
	}
	// The serialized writer lock is the default and optimistic mode the
	// opt-in (SPEC sqlite-vfs Q3); a Store with neither is refused, never
	// opened with writers that collide only at commit.
	if s.CheckWriterMode() != nil {
		return nil, sqlite3.SQLITE_CANTOPEN
	}
	// Without SQLITE_OPEN_CREATE (mode=ro, mode=rw) a missing database
	// fails to open, as on the OS VFS; only mode=rwc may create one.
	if flags&sqlite3.SQLITE_OPEN_CREATE == 0 {
		exists, err := s.Exists(ctx)
		if err != nil {
			return nil, resultCode(err, sqlite3.SQLITE_CANTOPEN)
		}
		if !exists {
			return nil, sqlite3.SQLITE_CANTOPEN
		}
	}
	return &dbFile{store: s, tls: tls}, sqlite3.SQLITE_OK
}

// registered reports whether VFS qrdb is registered.
func registered() bool {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	return reg.open != nil
}

// handles maps the id in each open sqlite3_file to its Go file.
var handles = struct {
	mu   sync.Mutex
	next uintptr
	m    map[uintptr]vfile
}{m: map[uintptr]vfile{}}

func putHandle(f vfile) uintptr {
	handles.mu.Lock()
	defer handles.mu.Unlock()
	handles.next++
	handles.m[handles.next] = f
	return handles.next
}

func getHandle(id uintptr) vfile {
	handles.mu.Lock()
	defer handles.mu.Unlock()
	return handles.m[id]
}

func takeHandle(id uintptr) vfile {
	handles.mu.Lock()
	defer handles.mu.Unlock()
	f := handles.m[id]
	delete(handles.m, id)
	return f
}
