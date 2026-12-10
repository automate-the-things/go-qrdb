// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package nodestore holds the on-disk layout of a standalone node store
// that pkg/server/lifecycle and sdk/go/node both need: the store roots under
// a data directory and the backend each one means, the read-only scan of
// those roots, the check that a configured path stays out of another
// backend's root, and the snapshot that undoes what a refused open created.
// It is internal: the public contract is localengine.CheckNodeStoreBackend and
// localengine.StoreBackendMismatchError (row 923, group 1).
package nodestore

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// LockName is the data-directory lock file NewLocalStorage holds over the
// store scan and the open.
const LockName = ".qrdb-node-store.lock"

// ObjstoreLSMDir is the objstore backend's local LSM root under the data
// directory.
const ObjstoreLSMDir = "objstore-lsm"

// Root is one node store root under a data directory.
type Root struct {
	// Dir is the root's name under the data directory.
	Dir string
	// Backend is the backend a store in Dir means.
	Backend database.BackendType
	// NotNodeStore reports an entry of Dir that is not part of a node
	// store. Nil: every entry is.
	NotNodeStore func(name string) bool
}

// Roots are the node store roots, in scan order. <dataDir>/objstore is the
// local object-store provider's default bucket, which the stores of
// backend objstore databases share with the node store (row #1862): only an
// entry the node store or the flat engine writes there is a node store.
var Roots = []Root{
	{Dir: "pebble", Backend: database.BackendPebble},
	{Dir: "file", Backend: database.BackendFile},
	{Dir: ObjstoreLSMDir, Backend: database.BackendObjstore},
	{Dir: "objstore", Backend: database.BackendObjstore, NotNodeStore: sharedBucketEntry},
}

// objstoreFormatMarker is the bucket-level format marker of
// pkg/storage/objstore (formatMarkerName), written by every store in the
// bucket, a database's included.
const objstoreFormatMarker = "qrdb-objstore-format"

// databaseStorePrefix and databaseInstanceLen name the bucket prefix of one
// objstore database's store: "db-" and 16 random bytes in lowercase hex
// (pkg/server/lifecycle objstoreDatabasePrefix, objstoreInstanceBytes).
const (
	databaseStorePrefix = "db-"
	databaseInstanceLen = 32
)

// sharedBucketEntry reports a bucket entry that is not a node store: the
// format marker (and a provider's sidecar of it) or a database store's
// prefix. The node store's objects are under "lsm", the flat engine's under
// "k/" and "h/"; neither is either name.
func sharedBucketEntry(name string) bool {
	if name == objstoreFormatMarker || strings.HasPrefix(name, objstoreFormatMarker+".") {
		return true
	}
	instance, ok := strings.CutPrefix(name, databaseStorePrefix)
	if !ok || len(instance) != databaseInstanceLen {
		return false
	}
	for _, c := range instance {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// FindOther reports the backend of the first root of a backend other than
// configured that holds a store. It reads and creates nothing else. A root
// that exists and is not empty is a store; an absent or empty root is not.
func FindOther(dataDir string, configured database.BackendType) (database.BackendType, bool, error) {
	if dataDir == "" {
		return "", false, nil
	}
	for _, root := range Roots {
		if root.Backend == configured {
			continue
		}
		held, err := holdsStore(filepath.Join(dataDir, root.Dir), root.NotNodeStore)
		if err != nil {
			return "", false, err
		}
		if held {
			return root.Backend, true, nil
		}
	}
	return "", false, nil
}

// Holds reports whether any store root of backend under dataDir holds a
// store: existing data a storage factory's store would be served over.
func Holds(dataDir string, backend database.BackendType) (bool, error) {
	if dataDir == "" {
		return false, nil
	}
	for _, root := range Roots {
		if root.Backend != backend {
			continue
		}
		held, err := holdsStore(filepath.Join(dataDir, root.Dir), root.NotNodeStore)
		if err != nil || held {
			return held, err
		}
	}
	return false, nil
}

// rootOpenAttempts bounds how often holdsStore opens a root that is a
// directory when its open reported it absent.
const rootOpenAttempts = 3

// openRoot opens a store root; tests replace it to place an open between a
// concurrent creation of the root.
var openRoot = os.Open

// holdsStore reports whether dir exists and holds at least one entry.
func holdsStore(dir string, notNodeStore func(string) bool) (bool, error) {
	var openErr error
	for attempt := 0; attempt < rootOpenAttempts; attempt++ {
		f, err := openRoot(dir)
		if err == nil {
			return rootHasEntry(f, notNodeStore)
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
		// os.Open reports ENOENT both for an absent root and for a root
		// entry (a symlink) whose target is unavailable, such as an
		// unmounted volume. Only an absent entry is an absent store: a
		// root that is there but cannot be resolved may hold one.
		info, lerr := os.Lstat(dir)
		if errors.Is(lerr, fs.ErrNotExist) {
			return false, nil
		}
		if lerr != nil {
			return false, lerr
		}
		openErr = err
		if !info.IsDir() {
			break
		}
		// A plain directory opens unless it was created between the open
		// and the Lstat: a concurrent opener of another backend is making
		// its root. Open it again rather than call it unresolved.
	}
	return false, &UnresolvedRootError{Path: dir, Err: openErr}
}

// rootHasEntry reports whether the opened root f lists at least one entry,
// and closes f before it returns.
func rootHasEntry(f *os.File, notNodeStore func(string) bool) (bool, error) {
	defer func() { _ = f.Close() }()
	for {
		names, err := f.Readdirnames(64)
		for _, name := range names {
			if notNodeStore == nil || !notNodeStore(name) {
				return true, nil
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return false, nil
			}
			return false, err
		}
	}
}

// UnresolvedRootError reports a store root entry that exists in the data
// directory but cannot be opened, such as a symlink to an unmounted volume:
// it may hold a store, so no other backend is opened beside it.
type UnresolvedRootError struct {
	// Path is the store root.
	Path string
	// Err is the error opening it.
	Err error
}

func (e *UnresolvedRootError) Error() string {
	return "nodestore: store root " + e.Path + " exists but cannot be resolved (is its volume mounted?): " + e.Err.Error()
}

// PathOverlapError is returned when a configured path is, or lies inside,
// the root of another backend's node store: the files written there would
// make that root look like a store of Backend, and the next boot with the
// same configuration would refuse its own store.
type PathOverlapError struct {
	// Setting names the configuration key, e.g. storage.wal_dir.
	Setting string
	// Path is the configured path.
	Path string
	// Root is the node store root it overlaps.
	Root string
	// Backend is the backend whose root Root is.
	Backend database.BackendType
}

// Error returns a human-readable description naming the setting.
func (e *PathOverlapError) Error() string {
	return "nodestore: " + e.Setting + " " + strconv.Quote(e.Path) + " lies in " + strconv.Quote(e.Root) +
		", the " + string(e.Backend) + " node store root; move " + e.Setting + " out of it"
}

// CheckPath refuses a path the configured backend writes to that is, or lies
// inside, another backend's root under dataDir. Both sides are compared with
// their existing symlink ancestors resolved, so a link into a root is found.
// An empty dataDir or path checks nothing.
func CheckPath(dataDir string, configured database.BackendType, setting, path string) error {
	if dataDir == "" || path == "" {
		return nil
	}
	target, err := resolve(path)
	if err != nil {
		return err
	}
	for _, root := range Roots {
		if root.Backend == configured {
			continue
		}
		dir, err := resolve(filepath.Join(dataDir, root.Dir))
		if err != nil {
			return err
		}
		if within(dir, target) {
			return &PathOverlapError{Setting: setting, Path: path, Root: filepath.Join(dataDir, root.Dir), Backend: root.Backend}
		}
	}
	return nil
}

// within reports whether target is dir or lies inside it.
func within(dir, target string) bool {
	rel, err := filepath.Rel(dir, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// maxLinks bounds the symlinks resolve follows, as the kernel's ELOOP does.
const maxLinks = 40

// resolve returns p made absolute with its longest existing ancestor's
// symlinks resolved; the part that does not exist yet is kept as written. A
// dangling symlink on the way is followed to its target, so a link to a root
// that does not exist yet still resolves into it.
func resolve(p string) (string, error) {
	return resolveLinks(p, 0)
}

func resolveLinks(p string, links int) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	cur, rest := abs, ""
	for {
		real, err := filepath.EvalSymlinks(cur)
		if err == nil {
			return filepath.Join(real, rest), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		if info, lerr := os.Lstat(cur); lerr == nil && info.Mode()&fs.ModeSymlink != 0 {
			if links >= maxLinks {
				return "", &fs.PathError{Op: "resolve", Path: p, Err: errors.New("too many levels of symbolic links")}
			}
			target, err := os.Readlink(cur)
			if err != nil {
				return "", err
			}
			if !filepath.IsAbs(target) {
				target = filepath.Join(filepath.Dir(cur), target)
			}
			return resolveLinks(filepath.Join(target, rest), links+1)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		rest = filepath.Join(filepath.Base(cur), rest)
		cur = parent
	}
}

// NoDataDirError is returned when a persistent node store is asked for with
// no data directory: it would be created relative to the working directory.
type NoDataDirError struct {
	// Backend is the persistent backend that was asked for.
	Backend database.BackendType
}

// Error returns a human-readable description.
func (e *NoDataDirError) Error() string {
	return "nodestore: a " + string(e.Backend) + " node store needs a data directory; only storage.backend \"memory\" opens without one"
}

// FactoryBackendError is returned when a composer's storage factory opens a
// store of another backend than storage.backend names: the node would treat
// it as the configured backend (a memory store as a durable one).
type FactoryBackendError struct {
	// Opened is the backend of the store the factory returned.
	Opened database.BackendType
	// Configured is the backend storage.backend selects.
	Configured database.BackendType
}

// Error returns a human-readable description naming storage.backend.
func (e *FactoryBackendError) Error() string {
	return "nodestore: the storage factory opened a " + string(e.Opened) + " store while storage.backend is " +
		strconv.Quote(string(e.Configured)) + "; the factory must open the backend storage.backend names"
}

// UnprovenFactoryStoreError refuses a storage factory's store whose backend
// nothing proves (BackendOf) over a data directory that already holds a
// store of the configured backend: a wrapped memory store would serve an
// empty catalog over that data and acknowledge writes a restart loses.
type UnprovenFactoryStoreError struct {
	// DataDir is the node's data directory.
	DataDir string
	// Configured is the backend storage.backend selects.
	Configured database.BackendType
}

func (e *UnprovenFactoryStoreError) Error() string {
	return "nodestore: " + e.DataDir + " holds a " + string(e.Configured) +
		" store and the storage factory returned a store whose backend cannot be proven; " +
		"return the store the backend opened, a wrapper with Unwrap() storage.Storage, or one reporting NodeStoreBackend()"
}

// BackendReporter is implemented by a node store whose concrete type alone
// does not name its backend.
type BackendReporter interface {
	NodeStoreBackend() database.BackendType
}

// BackendOf reports the backend of a store the node opened, when its type
// names one. A Pebble store is proven only when it is on disk
// (PebbleStorage.OnDisk): one NewFromDB wrapped is Pebble but unproven.
func BackendOf(stg storage.Storage) (database.BackendType, bool) {
	switch s := stg.(type) {
	case *memory.MemoryStorage:
		return database.BackendMemory, true
	case *file.Engine:
		return database.BackendFile, true
	case *pebbleStorage.PebbleStorage:
		// The type alone proves no durability: NewFromDB wraps a database
		// that may live on pebble's in-memory file system.
		return database.BackendPebble, s.OnDisk()
	case BackendReporter:
		return s.NodeStoreBackend(), true
	case interface{ Unwrap() storage.Storage }:
		// A wrapper that names the store it wraps proves what that store does.
		if inner := s.Unwrap(); inner != stg {
			return BackendOf(inner)
		}
		return "", false
	default:
		return "", false
	}
}
