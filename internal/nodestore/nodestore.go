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
// It is internal: the public contract is lifecycle.CheckNodeStoreBackend and
// lifecycle.StoreBackendMismatchError (row 923, group 1).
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
}

// Roots are the node store roots, in scan order. <dataDir>/objstore is the
// local object-store provider's default bucket.
var Roots = []Root{
	{Dir: "pebble", Backend: database.BackendPebble},
	{Dir: "file", Backend: database.BackendFile},
	{Dir: ObjstoreLSMDir, Backend: database.BackendObjstore},
	{Dir: "objstore", Backend: database.BackendObjstore},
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
		held, err := holdsStore(filepath.Join(dataDir, root.Dir))
		if err != nil {
			return "", false, err
		}
		if held {
			return root.Backend, true, nil
		}
	}
	return "", false, nil
}

// holdsStore reports whether dir exists and holds at least one entry.
func holdsStore(dir string) (bool, error) {
	f, err := os.Open(dir) //nolint:gosec // G304: dir is a fixed root under the node's configured data directory.
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = f.Close() }()
	names, err := f.Readdirnames(1)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	return len(names) > 0, nil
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
	return "nodestore: the storage factory opened a " + string(e.Opened) + " store, but storage.backend is " +
		strconv.Quote(string(e.Configured)) + "; set storage.backend to the backend the factory opens"
}

// BackendReporter is implemented by a node store whose concrete type alone
// does not name its backend.
type BackendReporter interface {
	NodeStoreBackend() database.BackendType
}

// BackendOf reports the backend of a store the node opened, when its type
// names one.
func BackendOf(stg storage.Storage) (database.BackendType, bool) {
	switch s := stg.(type) {
	case *memory.MemoryStorage:
		return database.BackendMemory, true
	case *file.Engine:
		return database.BackendFile, true
	case *pebbleStorage.PebbleStorage:
		return database.BackendPebble, true
	case BackendReporter:
		return s.NodeStoreBackend(), true
	default:
		return "", false
	}
}

// Snapshot records the state of a data directory's store roots and lock
// file, so an open that is refused after a factory ran can put back what it
// found.
type Snapshot struct {
	entries []snapEntry
}

type snapEntry struct {
	path    string
	existed bool
	empty   bool // an existing directory with no entries
}

// Take records which roots (and the lock file) exist under dataDir and which
// of them are empty. It reads only.
func Take(dataDir string) (*Snapshot, error) {
	s := &Snapshot{}
	if dataDir == "" {
		return s, nil
	}
	paths := make([]string, 0, len(Roots)+1)
	for _, root := range Roots {
		paths = append(paths, filepath.Join(dataDir, root.Dir))
	}
	paths = append(paths, filepath.Join(dataDir, LockName))
	for _, p := range paths {
		info, err := os.Lstat(p)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				s.entries = append(s.entries, snapEntry{path: p})
				continue
			}
			return nil, err
		}
		e := snapEntry{path: p, existed: true}
		if info.IsDir() {
			held, err := holdsStore(p)
			if err != nil {
				return nil, err
			}
			e.empty = !held
		}
		s.entries = append(s.entries, e)
	}
	return s, nil
}

// Restore removes each root (and the lock file) that was absent at Take and
// empties each root that was an empty directory then. A root that held a
// store at Take is left as it is.
func (s *Snapshot) Restore() error {
	var errs []error
	for _, e := range s.entries {
		switch {
		case !e.existed:
			if err := os.RemoveAll(e.path); err != nil {
				errs = append(errs, err)
			}
		case e.empty:
			names, err := os.ReadDir(e.path)
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					errs = append(errs, err)
				}
				continue
			}
			for _, n := range names {
				if err := os.RemoveAll(filepath.Join(e.path, n.Name())); err != nil {
					errs = append(errs, err)
				}
			}
		}
	}
	return errors.Join(errs...)
}
